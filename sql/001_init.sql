-- Reference catalog of monitored FX pairs
CREATE TABLE IF NOT EXISTS assets (
    symbol         VARCHAR(20) PRIMARY KEY,
    name           VARCHAR(80) NOT NULL,
    asset_type     VARCHAR(20) NOT NULL CHECK (asset_type IN ('fx', 'crypto', 'index')),
    quote_currency VARCHAR(10) NOT NULL,
    active         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Daily FX quotes anchored to deterministic UTC midnight of the BRL trading day
CREATE TABLE IF NOT EXISTS raw_quotes (
    id             BIGSERIAL PRIMARY KEY,
    asset_symbol   VARCHAR(20) NOT NULL REFERENCES assets(symbol),
    timeframe      VARCHAR(10) NOT NULL,
    candle_at      TIMESTAMPTZ NOT NULL,
    source         VARCHAR(40) NOT NULL,
    price_close    NUMERIC(20, 8) NOT NULL CHECK (price_close > 0),
    price_high     NUMERIC(20, 8),
    price_low      NUMERIC(20, 8),
    price_ask      NUMERIC(20, 8),
    pct_change_api NUMERIC(10, 4),
    raw_payload    JSONB NOT NULL,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_quotes_natural_key
        UNIQUE (asset_symbol, timeframe, candle_at, source)
);

CREATE INDEX IF NOT EXISTS idx_raw_quotes_lookup
    ON raw_quotes (asset_symbol, timeframe, candle_at DESC);

-- Derived technical indicators recomputed idempotently per asset/candle
CREATE TABLE IF NOT EXISTS technical_indicators (
    asset_symbol VARCHAR(20) NOT NULL REFERENCES assets(symbol),
    timeframe    VARCHAR(10) NOT NULL,
    candle_at    TIMESTAMPTZ NOT NULL,
    pct_change   NUMERIC(10, 4),
    sma_7        NUMERIC(20, 8),
    sma_20       NUMERIC(20, 8),
    rsi_14       NUMERIC(7, 4),
    bb_middle    NUMERIC(20, 8),
    bb_upper     NUMERIC(20, 8),
    bb_lower     NUMERIC(20, 8),
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (asset_symbol, timeframe, candle_at)
);

-- Deduplicated alerts generated from threshold rules
CREATE TABLE IF NOT EXISTS alerts (
    id              BIGSERIAL PRIMARY KEY,
    asset_symbol    VARCHAR(20) NOT NULL REFERENCES assets(symbol),
    timeframe       VARCHAR(10) NOT NULL,
    candle_at       TIMESTAMPTZ NOT NULL,
    rule_code       VARCHAR(50) NOT NULL,
    severity        VARCHAR(15) NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
    metric_value    NUMERIC(20, 8) NOT NULL,
    threshold_value NUMERIC(20, 8) NOT NULL,
    message         TEXT NOT NULL,
    channel         VARCHAR(30) NOT NULL DEFAULT 'log',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_alerts_dedup
        UNIQUE (asset_symbol, timeframe, candle_at, rule_code)
);

-- Brazilian Central Bank (SGS) macro series (e.g., PTAX USD sell and Selic target)
CREATE TABLE IF NOT EXISTS macro_series (
    series_code INTEGER NOT NULL,
    series_name VARCHAR(60) NOT NULL,
    ref_date    DATE NOT NULL,
    value       NUMERIC(20, 8) NOT NULL,
    source      VARCHAR(40) NOT NULL DEFAULT 'bcb_sgs',
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (series_code, ref_date)
);

-- Append-only execution audit log (one row per flow run)
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id              UUID PRIMARY KEY,
    flow_name           VARCHAR(100) NOT NULL,
    status              VARCHAR(20) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    provider            VARCHAR(40) NOT NULL,
    rows_fetched        INTEGER NOT NULL DEFAULT 0,
    rows_upserted       INTEGER NOT NULL DEFAULT 0,
    macro_upserted      INTEGER NOT NULL DEFAULT 0,
    indicators_upserted INTEGER NOT NULL DEFAULT 0,
    alerts_created      INTEGER NOT NULL DEFAULT 0,
    error_message       TEXT,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ
);

-- Analytical view reconciling AwesomeAPI USD-BRL with BCB PTAX and Selic
CREATE OR REPLACE VIEW vw_usd_daily_overview AS
SELECT
    (q.candle_at AT TIME ZONE 'UTC')::date AS ref_date,
    q.price_close                          AS awesome_bid,
    q.price_ask                            AS awesome_ask,
    ti.pct_change,
    ti.sma_7,
    ti.sma_20,
    ti.rsi_14,
    ti.bb_lower,
    ti.bb_upper,
    ptax.value                             AS bcb_ptax_sell,
    (q.price_close - ptax.value)           AS spread_vs_ptax,
    selic.value                            AS selic_target_pct
FROM raw_quotes q
LEFT JOIN technical_indicators ti
    ON ti.asset_symbol = q.asset_symbol
   AND ti.timeframe = q.timeframe
   AND ti.candle_at = q.candle_at
LEFT JOIN macro_series ptax
    ON ptax.series_code = 1
   AND ptax.ref_date = (q.candle_at AT TIME ZONE 'UTC')::date
LEFT JOIN macro_series selic
    ON selic.series_code = 432
   AND selic.ref_date = (q.candle_at AT TIME ZONE 'UTC')::date
WHERE q.asset_symbol = 'USD-BRL'
  AND q.timeframe = '1d'
ORDER BY ref_date DESC;

-- Idempotent seed of monitored FX pairs
INSERT INTO assets (symbol, name, asset_type, quote_currency)
VALUES
    ('USD-BRL', 'US Dollar / Brazilian Real', 'fx', 'BRL'),
    ('EUR-BRL', 'Euro / Brazilian Real', 'fx', 'BRL'),
    ('GBP-BRL', 'British Pound / Brazilian Real', 'fx', 'BRL')
ON CONFLICT (symbol) DO NOTHING;