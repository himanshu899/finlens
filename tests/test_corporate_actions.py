"""Tests for corporate actions ingestion."""

from __future__ import annotations

from datetime import date
from unittest.mock import AsyncMock, patch

import pytest

from market_data.ingestion.corporate_actions_ingestion import (
    CorporateActionsJob,
    _detect_action_type,
    _map_corporate_action_row,
    _parse_date,
    _parse_bonus_split_ratio,
    _parse_dividend_amount,
    upsert_corporate_actions,
)
from market_data.models.corporate_actions import ActionType


class TestParseDate:
    def test_parse_dd_mon_yyyy(self):
        assert _parse_date("15-MAR-2024") == date(2024, 3, 15)

    def test_parse_iso(self):
        assert _parse_date("2024-03-15") == date(2024, 3, 15)

    def test_parse_dd_mm_yyyy(self):
        assert _parse_date("15-03-2024") == date(2024, 3, 15)

    def test_parse_none(self):
        assert _parse_date(None) is None


class TestDetectActionType:
    @pytest.mark.parametrize(
        "purpose,expected",
        [
            ("Dividend - Rs. 15 per share", ActionType.DIVIDEND),
            ("DIVD - Final Dividend", ActionType.DIVIDEND),
            ("Bonus 1:2", ActionType.BONUS),
            ("Stock Split 1:10", ActionType.SPLIT),
            ("Stock Subdivision 1:5", ActionType.SPLIT),
            ("Rights Issue 1:4", ActionType.RIGHTS),
            ("Amalgamation with ABC Ltd", ActionType.MERGER),
            ("Merger of Subsidiaries", ActionType.MERGER),
            ("Demerger of business unit", ActionType.DEMERGER),
            ("Name Change to XYZ Ltd", ActionType.NAME_CHANGE),
            ("AGM", ActionType.OTHER),
        ],
    )
    def test_detects_correctly(self, purpose, expected):
        assert _detect_action_type(purpose) == expected


class TestParseBonusSplitRatio:
    def test_simple_ratio(self):
        num, den = _parse_bonus_split_ratio("Bonus 1:2")
        assert num == 1.0
        assert den == 2.0

    def test_decimal_ratio(self):
        num, den = _parse_bonus_split_ratio("Split 1.5:3.0")
        assert num == 1.5
        assert den == 3.0

    def test_no_ratio(self):
        num, den = _parse_bonus_split_ratio("Annual General Meeting")
        assert num is None
        assert den is None


class TestParseDividendAmount:
    def test_rs_prefix(self):
        assert _parse_dividend_amount("Rs. 5.00 per share") == pytest.approx(5.0)

    def test_inr_prefix(self):
        assert _parse_dividend_amount("INR 12.50 per share") == pytest.approx(12.5)

    def test_comma_in_amount(self):
        assert _parse_dividend_amount("Rs. 1,000 per share") == pytest.approx(1000.0)

    def test_no_amount(self):
        assert _parse_dividend_amount("Bonus 1:2") is None


class TestMapCorporateActionRow:
    def _make_row(self, **overrides):
        base = {
            "symbol": "RELIANCE",
            "isin": "INE002A01018",
            "series": "EQ",
            "purpose": "Dividend - Rs. 10.00 per share",
            "exDate": "15-MAR-2024",
            "recordDate": "16-MAR-2024",
        }
        base.update(overrides)
        return base

    def test_dividend_row_mapped(self):
        result = _map_corporate_action_row(self._make_row())
        assert result is not None
        assert result["symbol"] == "RELIANCE"
        assert result["action_type"] == ActionType.DIVIDEND
        assert result["ex_date"] == date(2024, 3, 15)
        assert result["dividend_amount"] == pytest.approx(10.0)

    def test_bonus_row_has_ratio(self):
        row = self._make_row(purpose="Bonus 1:2")
        result = _map_corporate_action_row(row)
        assert result is not None
        assert result["action_type"] == ActionType.BONUS
        assert result["ratio_numerator"] == 1.0
        assert result["ratio_denominator"] == 2.0

    def test_missing_symbol_returns_none(self):
        row = self._make_row(symbol="")
        assert _map_corporate_action_row(row) is None

    def test_missing_ex_date_returns_none(self):
        row = self._make_row(exDate="")
        assert _map_corporate_action_row(row) is None

    def test_missing_purpose_returns_none(self):
        row = self._make_row(purpose="")
        assert _map_corporate_action_row(row) is None


class TestUpsertCorporateActions:
    def test_empty_records_returns_zero(self, db_session):
        assert upsert_corporate_actions(db_session, []) == 0


class TestCorporateActionsJob:
    @pytest.fixture
    def mock_nse(self):
        client = AsyncMock()
        client.fetch_corporate_actions = AsyncMock(
            return_value=[
                {
                    "symbol": "RELIANCE",
                    "isin": "INE002A01018",
                    "series": "EQ",
                    "purpose": "Dividend - Rs. 10.00 per share",
                    "exDate": "15-MAR-2024",
                    "recordDate": "16-MAR-2024",
                },
                {
                    "symbol": "",  # should be skipped
                    "purpose": "Dividend",
                    "exDate": "15-MAR-2024",
                },
            ]
        )
        return client

    @pytest.mark.asyncio
    async def test_job_counts_correctly(self, mock_nse, db_session):
        job = CorporateActionsJob(session=db_session)
        with patch(
            "market_data.ingestion.corporate_actions_ingestion.upsert_corporate_actions",
            return_value=1,
        ):
            result = await job.run(mock_nse, lookback_days=30)

        assert result["fetched"] == 2
        assert result["skipped"] == 1
        assert result["upserted"] == 1

    @pytest.mark.asyncio
    async def test_job_publishes_to_kafka(self, mock_nse, db_session):
        mock_producer = AsyncMock()
        mock_producer.publish_batch = AsyncMock(return_value=1)
        job = CorporateActionsJob(session=db_session, producer=mock_producer)

        with patch(
            "market_data.ingestion.corporate_actions_ingestion.upsert_corporate_actions",
            return_value=1,
        ):
            result = await job.run(mock_nse, lookback_days=7)

        mock_producer.publish_batch.assert_called_once()
        assert result["published"] == 1

    @pytest.mark.asyncio
    async def test_job_date_range(self, mock_nse, db_session):
        """Verify from_date / to_date are computed from lookback_days."""
        job = CorporateActionsJob(session=db_session)
        with patch(
            "market_data.ingestion.corporate_actions_ingestion.upsert_corporate_actions",
            return_value=1,
        ):
            result = await job.run(mock_nse, lookback_days=14, to_date=date(2024, 3, 15))

        assert result["to_date"] == "2024-03-15"
        assert result["from_date"] == "2024-03-01"
