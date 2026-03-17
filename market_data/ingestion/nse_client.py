"""NSE REST API client.

NSE's public API requires a session cookie obtained from the home-page before
accepting API requests.  This client handles:

* Cookie initialisation (GET / to warm the session)
* Automatic retry with exponential back-off on 5xx / timeout
* Rate limiting (configurable requests-per-second)
* Parsing of EOD bhavcopy CSV data and corporate-action JSON

All HTTP I/O is done via ``httpx`` with a shared ``AsyncClient`` so connections
are pooled across calls.
"""

from __future__ import annotations

import asyncio
import csv
import io
import logging
import time
from datetime import date
from typing import Any

import httpx

from market_data.config import Settings, get_settings

logger = logging.getLogger(__name__)

# ── NSE public endpoints ──────────────────────────────────────────────────────
_NSE_BHAVCOPY_URL = (
    "{base}/content/historical/EQUITIES/{year}/{month}/{symbol}bhavcopy.csv"
)
_NSE_EQUITY_MASTER_URL = "{api}/equity-master"
_NSE_CORPORATE_ACTIONS_URL = "{api}/corporates-corporateActions"
_NSE_INDICES_STOCKS_URL = "{api}/equity-stockIndices"

_MONTH_SHORT = {
    1: "JAN", 2: "FEB", 3: "MAR", 4: "APR",
    5: "MAY", 6: "JUN", 7: "JUL", 8: "AUG",
    9: "SEP", 10: "OCT", 11: "NOV", 12: "DEC",
}


class NSEClientError(Exception):
    """Raised when the NSE client encounters an unrecoverable error."""


class NSEClient:
    """Async HTTP client for NSE public REST endpoints.

    Intended to be used as an async context manager::

        async with NSEClient() as client:
            rows = await client.fetch_eod_bhavcopy(date(2024, 3, 15))
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._client: httpx.AsyncClient | None = None
        self._last_request_time: float = 0.0
        self._min_interval: float = 1.0 / max(self._settings.nse_rate_limit_rps, 0.1)

    # ── Context manager ───────────────────────────────────────────────────────

    async def __aenter__(self) -> "NSEClient":
        self._client = httpx.AsyncClient(
            timeout=self._settings.nse_request_timeout,
            follow_redirects=True,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
                ),
                "Accept-Language": "en-US,en;q=0.9",
                "Accept-Encoding": "gzip, deflate, br",
            },
        )
        await self._warm_session()
        return self

    async def __aexit__(self, *_: Any) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    # ── Session warm-up ───────────────────────────────────────────────────────

    async def _warm_session(self) -> None:
        """GET the NSE home-page to obtain the required session cookies."""
        try:
            await self._get(self._settings.nse_base_url + "/")
            logger.debug("NSE session cookies initialised")
        except Exception as exc:  # noqa: BLE001
            logger.warning("NSE session warm-up failed: %s – continuing anyway", exc)

    # ── Low-level HTTP ────────────────────────────────────────────────────────

    async def _rate_limit(self) -> None:
        """Enforce the configured requests-per-second limit."""
        now = time.monotonic()
        sleep_for = self._min_interval - (now - self._last_request_time)
        if sleep_for > 0:
            await asyncio.sleep(sleep_for)
        self._last_request_time = time.monotonic()

    async def _get(self, url: str, **kwargs: Any) -> httpx.Response:
        """GET with retry / back-off logic."""
        assert self._client is not None, "Use NSEClient as an async context manager"

        last_exc: Exception | None = None
        for attempt in range(1, self._settings.nse_max_retries + 1):
            await self._rate_limit()
            try:
                resp = await self._client.get(url, **kwargs)
                resp.raise_for_status()
                return resp
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500:
                    raise  # 4xx – don't retry
                last_exc = exc
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc

            backoff = self._settings.nse_retry_backoff ** attempt
            logger.warning(
                "NSE request failed (attempt %d/%d, url=%s): %s – retrying in %.1fs",
                attempt, self._settings.nse_max_retries, url, last_exc, backoff,
            )
            await asyncio.sleep(backoff)

        raise NSEClientError(
            f"NSE request failed after {self._settings.nse_max_retries} retries: {last_exc}"
        )

    # ── Public API ────────────────────────────────────────────────────────────

    async def fetch_eod_bhavcopy(self, trade_date: date) -> list[dict[str, Any]]:
        """Download and parse the NSE EOD bhavcopy CSV for *trade_date*.

        Returns a list of row dicts with normalised column names.

        The bhavcopy URL pattern:
        ``https://www.nseindia.com/content/historical/EQUITIES/YYYY/MON/cmDDMONYYYYbhavcopy.csv``
        """
        month_short = _MONTH_SHORT[trade_date.month]
        filename = f"cm{trade_date.strftime('%d')}{month_short}{trade_date.year}"
        url = _NSE_BHAVCOPY_URL.format(
            base=self._settings.nse_base_url,
            year=trade_date.year,
            month=month_short,
            symbol=filename,
        )
        logger.info("Fetching NSE bhavcopy for %s: %s", trade_date, url)
        response = await self._get(url)
        return self._parse_bhavcopy_csv(response.text)

    async def fetch_equity_master(self) -> list[dict[str, Any]]:
        """Fetch the NSE equity master (symbol reference data).

        Returns a list of dicts containing symbol, ISIN, company name, series,
        industry, sector, and index membership flags.
        """
        url = _NSE_EQUITY_MASTER_URL.format(api=self._settings.nse_api_base_url)
        logger.info("Fetching NSE equity master from %s", url)
        response = await self._get(url)
        data = response.json()
        # The API returns a dict with an 'data' key containing a list of records
        if isinstance(data, dict) and "data" in data:
            return data["data"]
        if isinstance(data, list):
            return data
        return []

    async def fetch_corporate_actions(
        self,
        from_date: date,
        to_date: date,
        segment: str = "equities",
    ) -> list[dict[str, Any]]:
        """Fetch corporate actions from NSE for a given date range.

        Args:
            from_date: Start date (inclusive).
            to_date:   End date (inclusive).
            segment:   Market segment – ``"equities"`` (default) or ``"sme"``.

        Returns a list of raw corporate action dicts from the NSE API.
        """
        url = _NSE_CORPORATE_ACTIONS_URL.format(api=self._settings.nse_api_base_url)
        params = {
            "index": segment,
            "from_date": from_date.strftime("%d-%m-%Y"),
            "to_date": to_date.strftime("%d-%m-%Y"),
        }
        logger.info(
            "Fetching corporate actions %s → %s (segment=%s)", from_date, to_date, segment
        )
        response = await self._get(url, params=params)
        data = response.json()
        if isinstance(data, list):
            return data
        if isinstance(data, dict) and "data" in data:
            return data["data"]
        return []

    async def fetch_index_constituents(self, index_name: str = "NIFTY 50") -> list[str]:
        """Return a list of symbol strings that are members of *index_name*.

        Args:
            index_name: NSE index name, e.g. ``"NIFTY 50"``, ``"NIFTY 100"``.
        """
        url = _NSE_INDICES_STOCKS_URL.format(api=self._settings.nse_api_base_url)
        response = await self._get(url, params={"index": index_name})
        data = response.json()
        records = data.get("data", []) if isinstance(data, dict) else []
        return [r["symbol"] for r in records if isinstance(r, dict) and "symbol" in r]

    # ── CSV parsing ───────────────────────────────────────────────────────────

    @staticmethod
    def _parse_bhavcopy_csv(text: str) -> list[dict[str, Any]]:
        """Parse the NSE bhavcopy CSV into a list of normalised row dicts."""
        # NSE CSV has a header row; strip whitespace from field names.
        reader = csv.DictReader(io.StringIO(text.strip()))
        rows: list[dict[str, Any]] = []
        for row in reader:
            # Normalise column names: strip spaces, upper-case.
            normalised: dict[str, Any] = {k.strip(): v.strip() for k, v in row.items()}
            rows.append(normalised)
        return rows
