import json
from pathlib import Path

from src.providers.base import (
    FXDataProvider,
    NonRetryableProviderError,
    parse_awesome_daily,
    parse_bcb_sgs,
)
from src.schemas import MacroRecord, QuoteRecord


class MockFileDataProvider(FXDataProvider):
    """Offline provider reusing raw API JSON fixtures stored in data/mock."""

    def __init__(self, mock_dir: str, app_timezone: str) -> None:
        self._mock_dir = Path(mock_dir)
        self._app_timezone = app_timezone

    def _load_json(self, filename: str) -> object:
        path = self._mock_dir / filename
        if not path.exists():
            raise NonRetryableProviderError(f"Mock fixture not found: {path}")
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except ValueError as exc:
            raise NonRetryableProviderError(f"Invalid JSON in fixture {path}: {exc}") from exc

    def fetch_fx_daily(self, symbols: list[str], timeframe: str, lookback_candles: int) -> list[QuoteRecord]:
        quotes: list[QuoteRecord] = []
        for symbol in symbols:
            payload = self._load_json(f"{symbol}.json")
            parsed = parse_awesome_daily(
                symbol=symbol,
                timeframe=timeframe,
                payload=payload,
                source="awesomeapi",
                app_timezone=self._app_timezone,
            )
            quotes.extend(parsed[-lookback_candles:])
        return quotes

    def fetch_macro_series(self, series_list: list[tuple[int, str]], lookback_days: int) -> list[MacroRecord]:
        del lookback_days  # Fixtures already define the captured date window
        rows: list[MacroRecord] = []
        for code, name in series_list:
            payload = self._load_json(f"sgs_{code}.json")
            rows.extend(parse_bcb_sgs(series_code=code, series_name=name, payload=payload))
        return rows