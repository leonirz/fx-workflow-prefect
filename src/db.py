from contextlib import contextmanager
from typing import Iterator

import psycopg2
from psycopg2.extras import Json, execute_values

from src.schemas import AlertRecord, IndicatorRecord, MacroRecord, PricePoint, QuoteRecord


@contextmanager
def get_connection(dsn: str) -> Iterator[psycopg2.extensions.connection]:
    conn = psycopg2.connect(dsn)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def upsert_quotes(dsn: str, quotes: list[QuoteRecord]) -> int:
    if not quotes:
        return 0

    sql = """
        INSERT INTO raw_quotes (
            asset_symbol, timeframe, candle_at, source,
            price_close, price_high, price_low, price_ask,
            pct_change_api, raw_payload, ingested_at
        )
        VALUES %s
        ON CONFLICT (asset_symbol, timeframe, candle_at, source)
        DO UPDATE SET
            price_close = EXCLUDED.price_close,
            price_high = EXCLUDED.price_high,
            price_low = EXCLUDED.price_low,
            price_ask = EXCLUDED.price_ask,
            pct_change_api = EXCLUDED.pct_change_api,
            raw_payload = EXCLUDED.raw_payload,
            ingested_at = NOW();
    """
    rows = [
        (
            q.asset_symbol,
            q.timeframe,
            q.candle_at,
            q.source,
            q.price_close,
            q.price_high,
            q.price_low,
            q.price_ask,
            q.pct_change_api,
            Json(q.raw_payload),
        )
        for q in quotes
    ]
    with get_connection(dsn) as conn, conn.cursor() as cur:
        execute_values(
            cur,
            sql,
            rows,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
            page_size=500,
        )
    return len(rows)


def upsert_macro_series(dsn: str, records: list[MacroRecord]) -> int:
    if not records:
        return 0

    sql = """
        INSERT INTO macro_series (
            series_code, series_name, ref_date, value, source, raw_payload, ingested_at
        )
        VALUES %s
        ON CONFLICT (series_code, ref_date)
        DO UPDATE SET
            series_name = EXCLUDED.series_name,
            value = EXCLUDED.value,
            source = EXCLUDED.source,
            raw_payload = EXCLUDED.raw_payload,
            ingested_at = NOW();
    """
    rows = [
        (
            r.series_code,
            r.series_name,
            r.ref_date,
            r.value,
            r.source,
            Json(r.raw_payload),
        )
        for r in records
    ]
    with get_connection(dsn) as conn, conn.cursor() as cur:
        execute_values(
            cur,
            sql,
            rows,
            template="(%s, %s, %s, %s, %s, %s, NOW())",
            page_size=500,
        )
    return len(rows)


def fetch_price_series(dsn: str, symbol: str, timeframe: str) -> list[PricePoint]:
    sql = """
        SELECT asset_symbol, timeframe, candle_at, price_close
        FROM raw_quotes
        WHERE asset_symbol = %s AND timeframe = %s
        ORDER BY candle_at ASC;
    """
    with get_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, (symbol, timeframe))
        return [
            PricePoint(
                asset_symbol=row[0],
                timeframe=row[1],
                candle_at=row[2],
                price_close=row[3],
            )
            for row in cur.fetchall()
        ]


def upsert_indicators(dsn: str, indicators: list[IndicatorRecord]) -> int:
    if not indicators:
        return 0

    sql = """
        INSERT INTO technical_indicators (
            asset_symbol, timeframe, candle_at, pct_change,
            sma_7, sma_20, rsi_14, bb_middle, bb_upper, bb_lower, computed_at
        )
        VALUES %s
        ON CONFLICT (asset_symbol, timeframe, candle_at)
        DO UPDATE SET
            pct_change = EXCLUDED.pct_change,
            sma_7 = EXCLUDED.sma_7,
            sma_20 = EXCLUDED.sma_20,
            rsi_14 = EXCLUDED.rsi_14,
            bb_middle = EXCLUDED.bb_middle,
            bb_upper = EXCLUDED.bb_upper,
            bb_lower = EXCLUDED.bb_lower,
            computed_at = NOW();
    """
    rows = [
        (
            ind.asset_symbol,
            ind.timeframe,
            ind.candle_at,
            ind.pct_change,
            ind.sma_7,
            ind.sma_20,
            ind.rsi_14,
            ind.bb_middle,
            ind.bb_upper,
            ind.bb_lower,
        )
        for ind in indicators
    ]
    with get_connection(dsn) as conn, conn.cursor() as cur:
        execute_values(
            cur,
            sql,
            rows,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
            page_size=500,
        )
    return len(rows)


def insert_alerts_idempotent(dsn: str, alerts: list[AlertRecord]) -> list[AlertRecord]:
    """Insert alert candidates idempotently and return only newly created alerts."""
    if not alerts:
        return []

    sql = """
        INSERT INTO alerts (
            asset_symbol, timeframe, candle_at, rule_code, severity,
            metric_value, threshold_value, message, channel
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (asset_symbol, timeframe, candle_at, rule_code) DO NOTHING
        RETURNING id;
    """
    created: list[AlertRecord] = []
    with get_connection(dsn) as conn, conn.cursor() as cur:
        for alert in alerts:
            cur.execute(
                sql,
                (
                    alert.asset_symbol,
                    alert.timeframe,
                    alert.candle_at,
                    alert.rule_code,
                    alert.severity,
                    alert.metric_value,
                    alert.threshold_value,
                    alert.message,
                    alert.channel,
                ),
            )
            if cur.fetchone() is not None:
                created.append(alert)
    return created


def record_run_start(dsn: str, run_id: str, flow_name: str, provider: str) -> None:
    sql = """
        INSERT INTO pipeline_runs (run_id, flow_name, status, provider, started_at)
        VALUES (%s, %s, 'RUNNING', %s, NOW())
        ON CONFLICT (run_id) DO NOTHING;
    """
    with get_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, (run_id, flow_name, provider))


def record_run_success(
    dsn: str,
    run_id: str,
    flow_name: str,
    provider: str,
    rows_fetched: int,
    rows_upserted: int,
    macro_upserted: int,
    indicators_upserted: int,
    alerts_created: int,
) -> None:
    sql = """
        INSERT INTO pipeline_runs (
            run_id, flow_name, status, provider,
            rows_fetched, rows_upserted, macro_upserted,
            indicators_upserted, alerts_created, error_message,
            started_at, finished_at
        )
        VALUES (%s, %s, 'SUCCESS', %s, %s, %s, %s, %s, %s, NULL, NOW(), NOW())
        ON CONFLICT (run_id) DO UPDATE SET
            status = 'SUCCESS',
            rows_fetched = EXCLUDED.rows_fetched,
            rows_upserted = EXCLUDED.rows_upserted,
            macro_upserted = EXCLUDED.macro_upserted,
            indicators_upserted = EXCLUDED.indicators_upserted,
            alerts_created = EXCLUDED.alerts_created,
            error_message = NULL,
            finished_at = NOW();
    """
    with get_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            sql,
            (
                run_id,
                flow_name,
                provider,
                rows_fetched,
                rows_upserted,
                macro_upserted,
                indicators_upserted,
                alerts_created,
            ),
        )


def record_run_failure(
    dsn: str,
    run_id: str,
    flow_name: str,
    provider: str,
    error_message: str,
) -> None:
    sql = """
        INSERT INTO pipeline_runs (
            run_id, flow_name, status, provider, error_message, started_at, finished_at
        )
        VALUES (%s, %s, 'FAILED', %s, %s, NOW(), NOW())
        ON CONFLICT (run_id) DO UPDATE SET
            status = 'FAILED',
            error_message = EXCLUDED.error_message,
            finished_at = NOW();
    """
    with get_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, (run_id, flow_name, provider, error_message[:2000]))