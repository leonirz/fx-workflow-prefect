from abc import ABC, abstractmethod
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import ValidationError

from src.schemas import MacroRecord, QuoteRecord


class RetryableProviderError(RuntimeError):
    """Raised for transient upstream errors (timeouts, network, HTTP 429/5xx)."""


class NonRetryableProviderError(RuntimeError):
    """Raised for permanent errors (bad HTTP 4xx, malformed payload, missing fixture)."""


def _optional_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    return Decimal(str(value))


def parse_awesome_daily(
    symbol: str,
    timeframe: str,
    payload: Any,
    source: str,
    app_timezone: str,
) -> list[QuoteRecord]:
    """Parse AwesomeAPI /json/daily output and deduplicate by local trading date."""
    if not isinstance(payload, list):
        raise NonRetryableProviderError(
            f"Unexpected AwesomeAPI payload for {symbol}: expected list, got {type(payload).__name__}"
        )

    tz = ZoneInfo(app_timezone)
    # Track newest Unix timestamp per local calendar date to avoid duplicate conflict keys in one batch
    dedup: dict[datetime, tuple[int, QuoteRecord]] = {}

    for item in payload:
        if not isinstance(item, dict):
            raise NonRetryableProviderError(f"Invalid item in AwesomeAPI payload for {symbol}")
        try:
            raw_ts = int(item["timestamp"])
            local_date = datetime.fromtimestamp(raw_ts, tz=timezone.utc).astimezone(tz).date()
            # Store deterministic UTC midnight representing the BRL calendar day
            candle_at = datetime(local_date.year, local_date.month, local_date.day, tzinfo=timezone.utc)

            record = QuoteRecord(
                asset_symbol=symbol,
                timeframe=timeframe,
                candle_at=candle_at,
                source=source,
                price_close=Decimal(str(item["bid"])),
                price_high=_optional_decimal(item.get("high")),
                price_low=_optional_decimal(item.get("low")),
                price_ask=_optional_decimal(item.get("ask")),
                pct_change_api=_optional_decimal(item.get("pctChange")),
                raw_payload=item,
            )
        except (KeyError, ValueError, TypeError, ValidationError) as exc:
            raise NonRetryableProviderError(f"Failed parsing AwesomeAPI item for {symbol}: {exc}") from exc

        existing = dedup.get(candle_at)
        if existing is None or raw_ts >= existing[0]:
            dedup[candle_at] = (raw_ts, record)

    return [dedup[key][1] for key in sorted(dedup.keys())]


def parse_bcb_sgs(
    series_code: int,
    series_name: str,
    payload: Any,
    source: str = "bcb_sgs",
) -> list[MacroRecord]:
    """Parse Brazilian Central Bank SGS JSON array and deduplicate by reference date."""
    if not isinstance(payload, list):
        raise NonRetryableProviderError(
            f"Unexpected BCB SGS payload for series {series_code}: expected list"
        )

    dedup: dict[object, MacroRecord] = {}
    for item in payload:
        if not isinstance(item, dict):
            raise NonRetryableProviderError(f"Invalid item in BCB SGS series {series_code}")
        try:
            ref_date = datetime.strptime(str(item["data"]), "%d/%m/%Y").date()
            record = MacroRecord(
                series_code=series_code,
                series_name=series_name,
                ref_date=ref_date,
                value=Decimal(str(item["valor"])),
                source=source,
                raw_payload=item,
            )
        except (KeyError, ValueError, TypeError, ValidationError) as exc:
            raise NonRetryableProviderError(
                f"Failed parsing BCB SGS series {series_code}: {exc}"
            ) from exc

        dedup[ref_date] = record

    return sorted(dedup.values(), key=lambda rec: rec.ref_date)


class FXDataProvider(ABC):
    """Pluggable provider contract for FX quotes and BCB macro series."""

    @abstractmethod
    def fetch_fx_daily(self, symbols: list[str], timeframe: str, lookback_candles: int) -> list[QuoteRecord]:
        """Fetch historical daily FX candles for all configured symbols."""

    @abstractmethod
    def fetch_macro_series(self, series_list: list[tuple[int, str]], lookback_days: int) -> list[MacroRecord]:
        """Fetch daily macro observations from BCB SGS."""