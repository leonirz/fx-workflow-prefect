from decimal import Decimal, ROUND_HALF_UP
from statistics import pstdev

from src.schemas import IndicatorRecord, PricePoint


def _round_dec(value: float, places: int) -> Decimal:
    quant = Decimal("1").scaleb(-places)
    return Decimal(str(value)).quantize(quant, rounding=ROUND_HALF_UP)


def compute_indicators(series: list[PricePoint]) -> list[IndicatorRecord]:
    """Compute pct_change, SMA-7, SMA-20, Wilder RSI-14, and Bollinger(20, 2) in pure Python."""
    ordered = sorted(series, key=lambda p: p.candle_at)
    if not ordered:
        return []

    closes = [float(p.price_close) for p in ordered]
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]

    avg_gain: float | None = None
    avg_loss: float | None = None
    results: list[IndicatorRecord] = []

    for i, point in enumerate(ordered):
        # Percentage change vs previous close
        pct_change: Decimal | None = None
        if i >= 1 and closes[i - 1] != 0:
            pct_change = _round_dec(((closes[i] - closes[i - 1]) / closes[i - 1]) * 100.0, 4)

        # Simple Moving Averages
        sma_7_val = sum(closes[i - 6 : i + 1]) / 7.0 if i >= 6 else None
        sma_20_val = sum(closes[i - 19 : i + 1]) / 20.0 if i >= 19 else None

        # Bollinger Bands (20 periods, k=2 population standard deviation)
        bb_middle: Decimal | None = None
        bb_upper: Decimal | None = None
        bb_lower: Decimal | None = None
        if sma_20_val is not None:
            window_20 = closes[i - 19 : i + 1]
            std_20 = pstdev(window_20)
            bb_middle = _round_dec(sma_20_val, 8)
            bb_upper = _round_dec(sma_20_val + (2.0 * std_20), 8)
            bb_lower = _round_dec(sma_20_val - (2.0 * std_20), 8)

        # Wilder's smoothed RSI-14 (first value available at index 14 / 15th candle)
        rsi_val: Decimal | None = None
        if i == 14:
            initial = deltas[:14]
            avg_gain = sum(max(d, 0.0) for d in initial) / 14.0
            avg_loss = sum(max(-d, 0.0) for d in initial) / 14.0
        elif i > 14 and avg_gain is not None and avg_loss is not None:
            delta = deltas[i - 1]
            gain = max(delta, 0.0)
            loss = max(-delta, 0.0)
            avg_gain = ((avg_gain * 13.0) + gain) / 14.0
            avg_loss = ((avg_loss * 13.0) + loss) / 14.0

        if i >= 14 and avg_gain is not None and avg_loss is not None:
            if avg_gain == 0.0 and avg_loss == 0.0:
                rsi_float = 50.0
            elif avg_loss == 0.0:
                rsi_float = 100.0
            else:
                rs = avg_gain / avg_loss
                rsi_float = 100.0 - (100.0 / (1.0 + rs))
            rsi_val = _round_dec(rsi_float, 4)

        results.append(
            IndicatorRecord(
                asset_symbol=point.asset_symbol,
                timeframe=point.timeframe,
                candle_at=point.candle_at,
                pct_change=pct_change,
                sma_7=_round_dec(sma_7_val, 8) if sma_7_val is not None else None,
                sma_20=_round_dec(sma_20_val, 8) if sma_20_val is not None else None,
                rsi_14=rsi_val,
                bb_middle=bb_middle,
                bb_upper=bb_upper,
                bb_lower=bb_lower,
            )
        )

    return results