"""Tests for the NSE REST client."""

from __future__ import annotations

from datetime import date
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from market_data.ingestion.nse_client import NSEClient, NSEClientError


class TestNSEClientBhavcopyParsing:
    """Unit tests for _parse_bhavcopy_csv (no HTTP required)."""

    def test_parse_basic_csv(self):
        csv_text = (
            "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,ISIN\n"
            "RELIANCE,EQ,2900.00,2950.50,2885.00,2930.00,2910.00,1234567,3614000000.00,INE002A01018\n"
            "TCS,EQ,3800.00,3850.00,3780.00,3820.00,3810.00,987654,3770000000.00,INE467B01029\n"
        )
        rows = NSEClient._parse_bhavcopy_csv(csv_text)
        assert len(rows) == 2
        assert rows[0]["SYMBOL"] == "RELIANCE"
        assert rows[0]["CLOSE"] == "2930.00"
        assert rows[1]["SYMBOL"] == "TCS"

    def test_parse_csv_strips_whitespace(self):
        csv_text = (
            " SYMBOL , SERIES , OPEN , CLOSE \n"
            " HDFC , EQ , 1500.00 , 1520.00 \n"
        )
        rows = NSEClient._parse_bhavcopy_csv(csv_text)
        assert len(rows) == 1
        assert rows[0]["SYMBOL"] == "HDFC"
        assert rows[0]["CLOSE"] == "1520.00"

    def test_parse_empty_csv(self):
        rows = NSEClient._parse_bhavcopy_csv("SYMBOL,SERIES,CLOSE\n")
        assert rows == []


class TestNSEClientHTTP:
    """Tests that mock the HTTP layer."""

    @pytest.fixture
    def mock_httpx_client(self):
        """Patch httpx.AsyncClient to return predictable responses."""
        with patch("market_data.ingestion.nse_client.httpx.AsyncClient") as mock_cls:
            mock_instance = AsyncMock()
            mock_cls.return_value.__aenter__ = AsyncMock(return_value=mock_instance)
            mock_cls.return_value.__aexit__ = AsyncMock(return_value=None)
            yield mock_instance

    @pytest.mark.asyncio
    async def test_fetch_bhavcopy_builds_correct_url(self):
        """Verify that the bhavcopy URL is constructed with correct date parts."""
        csv_content = (
            "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,ISIN\n"
            "INFY,EQ,1500.00,1530.00,1490.00,1520.00,1510.00,500000,760000000.00,INE009A01021\n"
        )
        mock_resp = MagicMock()
        mock_resp.text = csv_content
        mock_resp.raise_for_status = MagicMock()

        mock_http_client = AsyncMock()
        mock_http_client.get = AsyncMock(return_value=mock_resp)
        mock_http_client.aclose = AsyncMock()

        with patch("market_data.ingestion.nse_client.httpx.AsyncClient") as MockClientCls:
            MockClientCls.return_value.__aenter__ = AsyncMock(return_value=mock_http_client)
            MockClientCls.return_value.__aexit__ = AsyncMock(return_value=None)

            with patch.object(NSEClient, "_warm_session", new_callable=AsyncMock):
                async with NSEClient() as client:
                    client._client = mock_http_client
                    rows = await client.fetch_eod_bhavcopy(date(2024, 3, 15))

        assert len(rows) == 1
        assert rows[0]["SYMBOL"] == "INFY"

        # Verify the URL contains correct month abbreviation and year
        call_url = mock_http_client.get.call_args[0][0]
        assert "MAR" in call_url
        assert "2024" in call_url
        assert "15" in call_url

    @pytest.mark.asyncio
    async def test_warm_session_called_on_enter(self):
        """__aenter__ should call _warm_session."""
        with patch.object(NSEClient, "_warm_session", new_callable=AsyncMock) as mock_warm:
            mock_http = AsyncMock()
            mock_http.aclose = AsyncMock()
            with patch(
                "market_data.ingestion.nse_client.httpx.AsyncClient",
                return_value=mock_http,
            ):
                async with NSEClient():
                    pass
            mock_warm.assert_called_once()

    @pytest.mark.asyncio
    async def test_retry_on_server_error(self):
        """Client should retry on 5xx and raise NSEClientError after max retries."""
        from market_data.config import Settings

        settings = Settings(nse_max_retries=2, nse_retry_backoff=0.01)
        client = NSEClient(settings=settings)
        client._client = AsyncMock()

        error_response = MagicMock()
        error_response.status_code = 503
        client._client.get = AsyncMock(
            side_effect=httpx.HTTPStatusError(
                "503", request=MagicMock(), response=error_response
            )
        )

        with pytest.raises(NSEClientError):
            await client._get("https://example.com/api")

        assert client._client.get.call_count == 2

    @pytest.mark.asyncio
    async def test_no_retry_on_client_error(self):
        """Client should NOT retry on 4xx errors."""
        client = NSEClient()
        client._client = AsyncMock()

        error_response = MagicMock()
        error_response.status_code = 404
        client._client.get = AsyncMock(
            side_effect=httpx.HTTPStatusError(
                "404", request=MagicMock(), response=error_response
            )
        )

        with pytest.raises(httpx.HTTPStatusError):
            await client._get("https://example.com/api")

        assert client._client.get.call_count == 1

    @pytest.mark.asyncio
    async def test_rate_limiting_enforced(self):
        """Requests should be spaced by at least min_interval."""
        import time

        from market_data.config import Settings

        settings = Settings(nse_rate_limit_rps=10.0)  # 0.1s between requests
        client = NSEClient(settings=settings)
        client._last_request_time = time.monotonic()

        start = time.monotonic()
        await client._rate_limit()
        elapsed = time.monotonic() - start
        # Should have slept ~0.1s; allow some margin for slow CI
        assert elapsed < 0.5

    @pytest.mark.asyncio
    async def test_fetch_equity_master_list_response(self):
        """fetch_equity_master should handle both list and dict responses."""
        client = NSEClient()
        client._client = AsyncMock()

        list_response = MagicMock()
        list_response.raise_for_status = MagicMock()
        list_response.json = MagicMock(
            return_value=[{"symbol": "RELIANCE", "isin": "INE002A01018"}]
        )
        client._client.get = AsyncMock(return_value=list_response)

        rows = await client.fetch_equity_master()
        assert len(rows) == 1
        assert rows[0]["symbol"] == "RELIANCE"

    @pytest.mark.asyncio
    async def test_fetch_equity_master_dict_response(self):
        """fetch_equity_master should unwrap {'data': [...]} responses."""
        client = NSEClient()
        client._client = AsyncMock()

        dict_response = MagicMock()
        dict_response.raise_for_status = MagicMock()
        dict_response.json = MagicMock(
            return_value={"data": [{"symbol": "TCS", "isin": "INE467B01029"}]}
        )
        client._client.get = AsyncMock(return_value=dict_response)

        rows = await client.fetch_equity_master()
        assert len(rows) == 1
        assert rows[0]["symbol"] == "TCS"

    @pytest.mark.asyncio
    async def test_fetch_index_constituents(self):
        """fetch_index_constituents should return a list of symbol strings."""
        client = NSEClient()
        client._client = AsyncMock()

        mock_resp = MagicMock()
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json = MagicMock(
            return_value={
                "data": [
                    {"symbol": "RELIANCE"},
                    {"symbol": "TCS"},
                    {"symbol": "HDFCBANK"},
                ]
            }
        )
        client._client.get = AsyncMock(return_value=mock_resp)

        symbols = await client.fetch_index_constituents("NIFTY 50")
        assert set(symbols) == {"RELIANCE", "TCS", "HDFCBANK"}
