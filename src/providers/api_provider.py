import time
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from src.providers.base import (
    FXDataProvider,
    NonRetryableProviderError,
    RetryableProviderError,
    parse_awesome_daily,
    parse_bcb_sgs,
)
from src.schemas import MacroRecord, QuoteRecord


class PublicAPIDataProvider(FXDataProvider):
    """Live HTTP provider backed by AwesomeAPI and Banco Central (SGS)."""

    def __init__(
        self,
        awesome_base_url: str,
        bcb_base_url: str,
        timeout_seconds: float,
        app_timezone: str,
    ) -> None:
        self._awesome_base_url = awesome_base_url.rstrip("/")
        self._bcb_base_url = bcb_base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._app_timezone = app_timezone
        self._headers = {"User-Agent": "fx-workflow-prefect/1.0"}

    def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        try:
            with httpx.Client(timeout=self._timeout, headers=self._headers, follow_redirects=True) as client:
                response = client.get(url, params=params)
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            raise RetryableProviderError(f"Network error calling {url}: {exc}") from exc

        if response.status_code == 429 or response.status_code >= 500:
            raise RetryableProviderError(
                f"Transient HTTP {response.status_code} from {url}: {response.text[:200]}"
            )
        if response.status_code >= 400:
            raise NonRetryableProviderError(
                f"Permanent HTTP {response.status_code} from {url}: {response.text[:200]}"
            )

        try:
            return response.json()
        except ValueError as exc:
            raise NonRetryableProviderError(f"Invalid JSON returned from {url}: {exc}") from exc

    def fetch_fx_daily(self, symbols: list[str], timeframe: str, lookback_candles: int) -> list[QuoteRecord]:
        all_quotes: list[QuoteRecord] = []
        for idx, symbol in enumerate(symbols):
            if idx > 0:
                # Avoid hammering AwesomeAPI CDN endpoints back-to-back
                time.sleep(0.5)
            url = f"{self._awesome_base_url}/json/daily/{symbol}/{lookback_candles}"
            payload = self._get_json(url)
            all_quotes.extend(
                parse_awesome_daily(
                    symbol=symbol,
                    timeframe=timeframe,
                    payload=payload,
                    source="awesomeapi",
                    app_timezone=self._app_timezone,
                )
            )
        return all_quotes

    def fetch_macro_series(self, series_list: list[tuple[int, str]], lookback_days: int) -> list[MacroRecord]:
        today_local = datetime.now(ZoneInfo(self._app_timezone)).date()
        start_date = today_local - timedelta(days=lookback_days)
        params = {
            "formato": "json",
            "dataInicial": start_date.strftime("%d/%m/%Y"),
            "dataFinal": today_local.strftime("%d/%m/%Y"),
        }

        all_rows: list[MacroRecord] = []
        for idx, (code, name) in enumerate(series_list):
            if idx > 0:
                time.sleep(0.5)
            url = f"{self._bcb_base_url}/dados/serie/bcdata.sgs.{code}/dados"
            payload = self._get_json(url, params=params)
            all_rows.extend(parse_bcb_sgs(series_code=code, series_name=name, payload=payload))
        return all_rows