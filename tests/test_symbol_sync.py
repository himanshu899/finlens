"""Tests for symbol master sync job."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from market_data.ingestion.symbol_sync import (
    SymbolSyncJob,
    _map_equity_master_row,
    _parse_date,
    upsert_symbols,
)


class TestParseDate:
    def test_parse_dmy_format(self):
        from datetime import date
        result = _parse_date("01-JAN-2020")
        assert result == date(2020, 1, 1)

    def test_parse_iso_format(self):
        from datetime import date
        result = _parse_date("2024-03-15")
        assert result == date(2024, 3, 15)

    def test_parse_none(self):
        assert _parse_date(None) is None

    def test_parse_empty_string(self):
        assert _parse_date("") is None

    def test_parse_invalid(self):
        assert _parse_date("not-a-date") is None


class TestMapEquityMasterRow:
    def test_maps_standard_fields(self):
        row = {
            "symbol": "RELIANCE",
            "isin": "INE002A01018",
            "companyName": "Reliance Industries Ltd",
            "series": "EQ",
            "industry": "Refineries & Marketing",
            "sector": "Oil & Gas",
            "macroSector": "Energy",
            "basicIndustry": "Refineries",
            "listingDate": "29-11-1995",
        }
        result = _map_equity_master_row(
            row,
            nifty50_set={"RELIANCE"},
            nifty100_set={"RELIANCE"},
            nifty500_set={"RELIANCE"},
        )
        assert result is not None
        assert result["symbol"] == "RELIANCE"
        assert result["isin"] == "INE002A01018"
        assert result["in_nifty50"] is True
        assert result["in_nifty100"] is True
        assert result["in_nifty500"] is True
        assert result["is_active"] is True

    def test_index_flags_false_for_non_index_symbol(self):
        row = {"symbol": "SMALLCAP", "isin": "INE999X01234"}
        result = _map_equity_master_row(
            row,
            nifty50_set=set(),
            nifty100_set=set(),
            nifty500_set=set(),
        )
        assert result is not None
        assert result["in_nifty50"] is False
        assert result["in_nifty100"] is False

    def test_returns_none_for_empty_symbol(self):
        row = {"symbol": "", "isin": "INE002A01018"}
        result = _map_equity_master_row(row, set(), set(), set())
        assert result is None

    def test_handles_missing_optional_fields(self):
        row = {"symbol": "XYZ"}
        result = _map_equity_master_row(row, set(), set(), set())
        assert result is not None
        assert result["isin"] is None
        assert result["company_name"] is None
        assert result["industry"] is None


class TestUpsertSymbols:
    def test_empty_records_returns_zero(self, db_session):
        assert upsert_symbols(db_session, []) == 0


class TestSymbolSyncJob:
    """Tests for SymbolSyncJob.run()."""

    @pytest.fixture
    def mock_nse(self):
        client = AsyncMock()
        client.fetch_equity_master = AsyncMock(
            return_value=[
                {
                    "symbol": "RELIANCE",
                    "isin": "INE002A01018",
                    "companyName": "Reliance Industries",
                    "series": "EQ",
                },
                {
                    "symbol": "TCS",
                    "isin": "INE467B01029",
                    "companyName": "Tata Consultancy Services",
                    "series": "EQ",
                },
            ]
        )
        client.fetch_index_constituents = AsyncMock(return_value=["RELIANCE"])
        return client

    @pytest.mark.asyncio
    async def test_sync_returns_ok_status(self, mock_nse, db_session):
        job = SymbolSyncJob(session=db_session)
        with patch(
            "market_data.ingestion.symbol_sync.upsert_symbols",
            return_value=2,
        ):
            result = await job.run(mock_nse)

        assert result["status"] == "ok"
        assert result["fetched"] == 2
        assert result["upserted"] == 2

    @pytest.mark.asyncio
    async def test_sync_handles_equity_master_failure(self, db_session):
        """If equity master fetch fails, job should return error status."""
        client = AsyncMock()
        client.fetch_equity_master = AsyncMock(
            side_effect=Exception("Connection refused")
        )
        client.fetch_index_constituents = AsyncMock(return_value=[])

        job = SymbolSyncJob(session=db_session)
        result = await job.run(client)
        assert result["status"] == "error"
        assert "error" in result

    @pytest.mark.asyncio
    async def test_sync_handles_index_fetch_failure_gracefully(self, db_session):
        """Index constituent failures should not abort the sync."""
        client = AsyncMock()
        client.fetch_equity_master = AsyncMock(
            return_value=[{"symbol": "RELIANCE", "isin": "INE002A01018"}]
        )
        # One index fails, others succeed
        client.fetch_index_constituents = AsyncMock(
            side_effect=[Exception("timeout"), ["RELIANCE"], ["RELIANCE"]]
        )

        job = SymbolSyncJob(session=db_session)
        with patch(
            "market_data.ingestion.symbol_sync.upsert_symbols",
            return_value=1,
        ):
            result = await job.run(client)

        assert result["status"] == "ok"

    @pytest.mark.asyncio
    async def test_sync_publishes_to_kafka(self, mock_nse, db_session):
        """Job should call producer.publish_batch when a producer is attached."""
        mock_producer = AsyncMock()
        mock_producer.publish_batch = AsyncMock(return_value=2)
        job = SymbolSyncJob(session=db_session, producer=mock_producer)

        with patch(
            "market_data.ingestion.symbol_sync.upsert_symbols",
            return_value=2,
        ):
            result = await job.run(mock_nse)

        mock_producer.publish_batch.assert_called_once()
        assert result["published"] == 2
