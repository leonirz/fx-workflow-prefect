from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class QuoteRecord(BaseModel):
    """Normalized FX daily quote ready for persistence."""

    model_config = ConfigDict(frozen=True)

    asset_symbol: str
    timeframe: str
    candle_at: datetime
    source: str
    price_close: Decimal = Field(gt=0)
    price_high: Decimal | None = None
    price_low: Decimal | None = None
    price_ask: Decimal | None = None
    pct_change_api: Decimal | None = None
    raw_payload: dict[str, Any]


class PricePoint(BaseModel):
    """Minimal series item loaded from PostgreSQL for indicator calculations."""

    model_config = ConfigDict(frozen=True)

    asset_symbol: str
    timeframe: str
    candle_at: datetime
    price_close: Decimal


class IndicatorRecord(BaseModel):
    """Calculated technical indicators anchored to a single FX candle."""

    model_config = ConfigDict(frozen=True)

    asset_symbol: str
    timeframe: str
    candle_at: datetime
    pct_change: Decimal | None = None
    sma_7: Decimal | None = None
    sma_20: Decimal | None = None
    rsi_14: Decimal | None = None
    bb_middle: Decimal | None = None
    bb_upper: Decimal | None = None
    bb_lower: Decimal | None = None


class AlertRecord(BaseModel):
    """Threshold alert candidate or newly persisted alert."""

    model_config = ConfigDict(frozen=True)

    asset_symbol: str
    timeframe: str
    candle_at: datetime
    rule_code: str
    severity: Literal["INFO", "WARNING", "CRITICAL"]
    metric_value: Decimal
    threshold_value: Decimal
    message: str
    channel: str = "log"


class MacroRecord(BaseModel):
    """Single observation from a Brazilian Central Bank (SGS) series."""

    model_config = ConfigDict(frozen=True)

    series_code: int
    series_name: str
    ref_date: date
    value: Decimal
    source: str = "bcb_sgs"
    raw_payload: dict[str, Any]