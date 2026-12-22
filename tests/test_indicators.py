from datetime import datetime, timedelta, timezone
from decimal import Decimal

from src.alerts import evaluate_alerts
from src.indicators import compute_indicators
from src.schemas import PricePoint


def _build_series(values: list[float]) -> list[PricePoint]:
    base = datetime(2026, 10, 1, tzinfo=timezone.utc)
    return [
        PricePoint(
            asset_symbol="USD-BRL",
            timeframe="1d",
            candle_at=base + timedelta(days=i),
            price_close=Decimal(str(val)),
        )
        for i, val in enumerate(values)
    ]


def test_constant_series_indicators():
    series = _build_series([5.50] * 25)
    result = compute_indicators(series)
    last = result[-1]

    assert last.pct_change == Decimal("0.0000")
    assert last.sma_7 == Decimal("5.50000000")
    assert last.sma_20 == Decimal("5.50000000")
    assert last.rsi_14 == Decimal("50.0000")
    assert last.bb_upper == last.bb_middle == last.bb_lower


def test_strictly_rising_and_falling_rsi_bounds():
    rising = compute_indicators(_build_series([5.0 + i * 0.1 for i in range(25)]))
    falling = compute_indicators(_build_series([8.0 - i * 0.1 for i in range(25)]))

    assert rising[-1].rsi_14 == Decimal("100.0000")
    assert rising[-1].sma_7 > rising[-1].sma_20
    assert falling[-1].rsi_14 == Decimal("0.0000")
    assert falling[-1].sma_7 < falling[-1].sma_20


def test_insufficient_history_returns_none_for_long_windows():
    series = _build_series([5.0 + i * 0.05 for i in range(10)])
    result = compute_indicators(series)

    assert result[5].sma_7 is None
    assert result[6].sma_7 is not None
    assert result[-1].rsi_14 is None
    assert result[-1].sma_20 is None
    assert result[-1].bb_upper is None


def test_alerts_trigger_on_sharp_move_and_overbought():
    values = [5.0 + i * 0.05 for i in range(24)] + [6.5]
    series = _build_series(values)
    indicators = compute_indicators(series)
    closes = {(p.asset_symbol, p.timeframe, p.candle_at.isoformat()): p.price_close for p in series}

    alerts = evaluate_alerts(
        indicators=indicators,
        closes_by_key=closes,
        pct_change_threshold=1.0,
        rsi_overbought=65.0,
        rsi_oversold=35.0,
    )
    codes = {a.rule_code for a in alerts}
    assert "PRICE_SPIKE_UP" in codes
    assert "RSI_OVERBOUGHT" in codes
    assert "BB_BREAK_HIGH" in codes