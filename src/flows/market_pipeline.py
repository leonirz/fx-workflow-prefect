import json
from decimal import Decimal
from typing import Optional
from uuid import uuid4

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run as runtime_flow_run

from src.alerts import dispatch_webhook_notifications, evaluate_alerts
from src.config import get_settings
from src.db import (
    fetch_price_series,
    insert_alerts_idempotent,
    record_run_failure,
    record_run_start,
    record_run_success,
    upsert_indicators,
    upsert_macro_series,
    upsert_quotes,
)
from src.indicators import compute_indicators
from src.providers.api_provider import PublicAPIDataProvider
from src.providers.base import (
    FXDataProvider,
    NonRetryableProviderError,
    RetryableProviderError,
)
from src.providers.mock_provider import MockFileDataProvider
from src.schemas import IndicatorRecord, MacroRecord, QuoteRecord


def _build_provider(provider_name: str) -> FXDataProvider:
    settings = get_settings()
    if provider_name == "mock":
        return MockFileDataProvider(mock_dir=settings.mock_dir, app_timezone=settings.app_timezone)
    return PublicAPIDataProvider(
        awesome_base_url=settings.awesome_api_base_url,
        bcb_base_url=settings.bcb_api_base_url,
        timeout_seconds=settings.api_timeout_seconds,
        app_timezone=settings.app_timezone,
    )


def _should_retry(task_obj, task_run, state) -> bool:
    """Retry only transient errors; fail fast on schema or HTTP 4xx errors."""
    del task_obj, task_run
    try:
        state.result(raise_on_failure=True)
    except NonRetryableProviderError:
        return False
    except Exception:
        return True
    return False


def _on_failure_hook(flow_obj, flow_run_obj, state) -> None:
    settings = get_settings()
    run_id = str(flow_run_obj.id)
    error_msg = state.message or "Flow failed without detailed state message"
    params = flow_run_obj.parameters or {}
    provider_name = params.get("provider_override") or settings.data_provider
    try:
        record_run_failure(
            dsn=settings.postgres_dsn,
            run_id=run_id,
            flow_name=flow_obj.name,
            provider=provider_name,
            error_message=error_msg,
        )
    except Exception as exc:
        print(json.dumps({"event": "audit_hook_error", "run_id": run_id, "error": str(exc)}))


def _on_completion_hook(flow_obj, flow_run_obj, state) -> None:
    del state
    print(
        json.dumps(
            {
                "event": "flow_completed",
                "flow_name": flow_obj.name,
                "run_id": str(flow_run_obj.id),
            }
        )
    )


@task(
    name="extract-fx-quotes",
    retries=3,
    retry_delay_seconds=[5, 10, 20],
    retry_condition_fn=_should_retry,
)
def extract_fx_quotes(provider_name: str, simulate_failure: bool) -> list[QuoteRecord]:
    logger = get_run_logger()
    settings = get_settings()
    if simulate_failure:
        logger.warning("SIMULATE_FAILURE enabled — raising retryable upstream error")
        raise RetryableProviderError("Simulated upstream FX API timeout/failure for resilience test")

    provider = _build_provider(provider_name)
    quotes = provider.fetch_fx_daily(
        symbols=settings.fx_pairs_list,
        timeframe=settings.timeframe,
        lookback_candles=settings.lookback_candles,
    )
    logger.info("Extracted %d FX quotes using provider='%s'", len(quotes), provider_name)
    return quotes


@task(
    name="extract-bcb-macro",
    retries=3,
    retry_delay_seconds=[5, 10, 20],
    retry_condition_fn=_should_retry,
)
def extract_bcb_macro(provider_name: str) -> list[MacroRecord]:
    logger = get_run_logger()
    settings = get_settings()
    provider = _build_provider(provider_name)
    records = provider.fetch_macro_series(
        series_list=settings.bcb_series_list,
        lookback_days=settings.bcb_lookback_days,
    )
    logger.info("Extracted %d BCB SGS macro observations using provider='%s'", len(records), provider_name)
    return records


@task(name="load-fx-quotes", retries=2, retry_delay_seconds=5)
def load_fx_quotes(quotes: list[QuoteRecord]) -> int:
    logger = get_run_logger()
    settings = get_settings()
    count = upsert_quotes(settings.postgres_dsn, quotes)
    logger.info("Upserted %d FX quotes into raw_quotes", count)
    return count


@task(name="load-bcb-macro", retries=2, retry_delay_seconds=5)
def load_bcb_macro(records: list[MacroRecord]) -> int:
    logger = get_run_logger()
    settings = get_settings()
    count = upsert_macro_series(settings.postgres_dsn, records)
    logger.info("Upserted %d macro observations into macro_series", count)
    return count


@task(name="compute-and-load-indicators")
def compute_and_load_indicators(
    symbols: list[str],
    timeframe: str,
) -> tuple[int, list[IndicatorRecord], dict[tuple[str, str, str], Decimal]]:
    logger = get_run_logger()
    settings = get_settings()
    all_indicators: list[IndicatorRecord] = []
    closes_by_key: dict[tuple[str, str, str], Decimal] = {}

    for symbol in symbols:
        series = fetch_price_series(settings.postgres_dsn, symbol=symbol, timeframe=timeframe)
        for point in series:
            closes_by_key[(point.asset_symbol, point.timeframe, point.candle_at.isoformat())] = point.price_close
        all_indicators.extend(compute_indicators(series))

    upserted = upsert_indicators(settings.postgres_dsn, all_indicators)
    logger.info("Computed and upserted %d technical indicator rows", upserted)
    return upserted, all_indicators, closes_by_key


@task(name="evaluate-and-dispatch-alerts")
def evaluate_and_dispatch_alerts(
    indicators: list[IndicatorRecord],
    closes_by_key: dict[tuple[str, str, str], Decimal],
) -> int:
    logger = get_run_logger()
    settings = get_settings()
    channel = "webhook" if settings.alert_webhook_url else "log"

    candidates = evaluate_alerts(
        indicators=indicators,
        closes_by_key=closes_by_key,
        pct_change_threshold=settings.alert_pct_change_threshold,
        rsi_overbought=settings.alert_rsi_overbought,
        rsi_oversold=settings.alert_rsi_oversold,
        channel=channel,
    )
    created = insert_alerts_idempotent(settings.postgres_dsn, candidates)

    for alert in created:
        logger.info("ALERT [%s] %s", alert.severity, alert.message)

    dispatch_webhook_notifications(
        alerts=created,
        webhook_url=settings.alert_webhook_url,
        timeout_seconds=settings.api_timeout_seconds,
    )
    logger.info("Alert evaluation complete: %d candidates, %d newly created", len(candidates), len(created))
    return len(created)


@flow(
    name="fx-bcb-market-pipeline",
    log_prints=True,
    on_completion=[_on_completion_hook],
    on_failure=[_on_failure_hook],
)
def market_pipeline(
    simulate_failure: Optional[bool] = None,
    provider_override: Optional[str] = None,
) -> dict[str, int]:
    """Orchestrate FX quote ingestion, BCB macro series sync, indicators, and idempotent alerts."""
    logger = get_run_logger()
    settings = get_settings()

    run_id = str(runtime_flow_run.id or uuid4())
    active_provider = provider_override or settings.data_provider
    force_failure = settings.simulate_failure if simulate_failure is None else simulate_failure

    record_run_start(
        dsn=settings.postgres_dsn,
        run_id=run_id,
        flow_name="fx-bcb-market-pipeline",
        provider=active_provider,
    )

    quotes = extract_fx_quotes(provider_name=active_provider, simulate_failure=force_failure)
    macro_rows = extract_bcb_macro(provider_name=active_provider)

    quotes_upserted = load_fx_quotes(quotes)
    macro_upserted = load_bcb_macro(macro_rows)

    indicators_upserted, indicators, closes_by_key = compute_and_load_indicators(
        symbols=settings.fx_pairs_list,
        timeframe=settings.timeframe,
    )
    alerts_created = evaluate_and_dispatch_alerts(
        indicators=indicators,
        closes_by_key=closes_by_key,
    )

    record_run_success(
        dsn=settings.postgres_dsn,
        run_id=run_id,
        flow_name="fx-bcb-market-pipeline",
        provider=active_provider,
        rows_fetched=len(quotes),
        rows_upserted=quotes_upserted,
        macro_upserted=macro_upserted,
        indicators_upserted=indicators_upserted,
        alerts_created=alerts_created,
    )

    summary = {
        "rows_fetched": len(quotes),
        "rows_upserted": quotes_upserted,
        "macro_upserted": macro_upserted,
        "indicators_upserted": indicators_upserted,
        "alerts_created": alerts_created,
    }
    logger.info("Pipeline finished successfully: %s", json.dumps(summary))
    return summary


def _build_cron_schedule(cron_expr: str, tz_name: str):
    try:
        from prefect.schedules import Cron

        return Cron(cron_expr, timezone=tz_name)
    except ImportError:
        from prefect.client.schemas.schedules import CronSchedule

        return CronSchedule(cron=cron_expr, timezone=tz_name)


if __name__ == "__main__":
    cfg = get_settings()
    schedule = _build_cron_schedule(cfg.pipeline_cron, cfg.app_timezone)
    market_pipeline.serve(
        name="fx-bcb-daily-monitoring",
        schedules=[schedule],
        tags=["finance", "fx", "bcb"],
        parameters={"simulate_failure": None, "provider_override": None},
    )