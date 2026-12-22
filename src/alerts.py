import logging
from decimal import Decimal

import httpx

from src.schemas import AlertRecord, IndicatorRecord

logger = logging.getLogger(__name__)


def evaluate_alerts(
    indicators: list[IndicatorRecord],
    closes_by_key: dict[tuple[str, str, str], Decimal],
    pct_change_threshold: float,
    rsi_overbought: float,
    rsi_oversold: float,
    channel: str = "log",
) -> list[AlertRecord]:
    """Evaluate threshold and crossover rules across ordered indicators for each asset."""
    by_asset: dict[tuple[str, str], list[IndicatorRecord]] = {}
    for ind in indicators:
        by_asset.setdefault((ind.asset_symbol, ind.timeframe), []).append(ind)

    pct_thr = Decimal(str(pct_change_threshold))
    rsi_high = Decimal(str(rsi_overbought))
    rsi_low = Decimal(str(rsi_oversold))
    alerts: list[AlertRecord] = []

    for (_, _), series in by_asset.items():
        ordered = sorted(series, key=lambda rec: rec.candle_at)
        prev: IndicatorRecord | None = None

        for curr in ordered:
            close_key = (curr.asset_symbol, curr.timeframe, curr.candle_at.isoformat())
            close_price = closes_by_key.get(close_key)
            ref_day = curr.candle_at.strftime("%Y-%m-%d")

            if curr.pct_change is not None:
                if curr.pct_change >= pct_thr:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="PRICE_SPIKE_UP",
                            severity="WARNING",
                            metric_value=curr.pct_change,
                            threshold_value=pct_thr,
                            message=f"{curr.asset_symbol} rose {curr.pct_change}% on {ref_day} (>= {pct_thr}%)",
                            channel=channel,
                        )
                    )
                elif curr.pct_change <= -pct_thr:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="PRICE_DROP",
                            severity="WARNING",
                            metric_value=curr.pct_change,
                            threshold_value=-pct_thr,
                            message=f"{curr.asset_symbol} fell {curr.pct_change}% on {ref_day} (<= -{pct_thr}%)",
                            channel=channel,
                        )
                    )

            if curr.rsi_14 is not None:
                if curr.rsi_14 >= rsi_high:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="RSI_OVERBOUGHT",
                            severity="WARNING",
                            metric_value=curr.rsi_14,
                            threshold_value=rsi_high,
                            message=f"{curr.asset_symbol} RSI-14={curr.rsi_14} on {ref_day} (>= {rsi_high})",
                            channel=channel,
                        )
                    )
                elif curr.rsi_14 <= rsi_low:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="RSI_OVERSOLD",
                            severity="WARNING",
                            metric_value=curr.rsi_14,
                            threshold_value=rsi_low,
                            message=f"{curr.asset_symbol} RSI-14={curr.rsi_14} on {ref_day} (<= {rsi_low})",
                            channel=channel,
                        )
                    )

            if close_price is not None and curr.bb_upper is not None and curr.bb_lower is not None:
                if close_price > curr.bb_upper:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="BB_BREAK_HIGH",
                            severity="INFO",
                            metric_value=close_price,
                            threshold_value=curr.bb_upper,
                            message=f"{curr.asset_symbol} closed at {close_price} above BB upper ({curr.bb_upper}) on {ref_day}",
                            channel=channel,
                        )
                    )
                elif close_price < curr.bb_lower:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="BB_BREAK_LOW",
                            severity="INFO",
                            metric_value=close_price,
                            threshold_value=curr.bb_lower,
                            message=f"{curr.asset_symbol} closed at {close_price} below BB lower ({curr.bb_lower}) on {ref_day}",
                            channel=channel,
                        )
                    )

            if (
                prev is not None
                and prev.sma_7 is not None
                and prev.sma_20 is not None
                and curr.sma_7 is not None
                and curr.sma_20 is not None
            ):
                if prev.sma_7 <= prev.sma_20 and curr.sma_7 > curr.sma_20:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="MA_CROSS_UP",
                            severity="INFO",
                            metric_value=curr.sma_7,
                            threshold_value=curr.sma_20,
                            message=f"{curr.asset_symbol} SMA-7 crossed above SMA-20 on {ref_day}",
                            channel=channel,
                        )
                    )
                elif prev.sma_7 >= prev.sma_20 and curr.sma_7 < curr.sma_20:
                    alerts.append(
                        AlertRecord(
                            asset_symbol=curr.asset_symbol,
                            timeframe=curr.timeframe,
                            candle_at=curr.candle_at,
                            rule_code="MA_CROSS_DOWN",
                            severity="INFO",
                            metric_value=curr.sma_7,
                            threshold_value=curr.sma_20,
                            message=f"{curr.asset_symbol} SMA-7 crossed below SMA-20 on {ref_day}",
                            channel=channel,
                        )
                    )

            prev = curr

    return alerts


def dispatch_webhook_notifications(alerts: list[AlertRecord], webhook_url: str, timeout_seconds: float) -> None:
    """Send optional webhook notifications for newly inserted alerts without failing the pipeline."""
    if not webhook_url or not alerts:
        return

    payload = {
        "source": "fx-workflow-prefect",
        "count": len(alerts),
        "alerts": [
            {
                "symbol": a.asset_symbol,
                "date": a.candle_at.strftime("%Y-%m-%d"),
                "rule": a.rule_code,
                "severity": a.severity,
                "message": a.message,
            }
            for a in alerts[:20]
        ],
    }
    try:
        with httpx.Client(timeout=timeout_seconds) as client:
            resp = client.post(webhook_url, json=payload)
            resp.raise_for_status()
    except httpx.HTTPError as exc:
        logger.warning("Optional alert webhook failed (alerts remain saved in DB): %s", exc)