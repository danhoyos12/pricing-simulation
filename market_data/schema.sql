CREATE TABLE IF NOT EXISTS market_products (
    id VARCHAR PRIMARY KEY,
    base_currency VARCHAR,
    quote_currency VARCHAR,
    status VARCHAR,
    trading_disabled BOOLEAN,
    raw_json JSON,
    last_updated TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS candles (
    product_id VARCHAR NOT NULL,
    granularity INTEGER NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    low DOUBLE NOT NULL,
    high DOUBLE NOT NULL,
    open DOUBLE NOT NULL,
    close DOUBLE NOT NULL,
    volume DOUBLE NOT NULL,
    last_updated TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (product_id, granularity, time)
);
CREATE TABLE IF NOT EXISTS ingestion_state (
    product_id VARCHAR NOT NULL,
    granularity INTEGER NOT NULL,
    next_start BIGINT NOT NULL,
    last_updated TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (product_id, granularity)
);
CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id VARCHAR PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    mode VARCHAR NOT NULL,
    granularity INTEGER NOT NULL,
    status VARCHAR NOT NULL,
    products INTEGER,
    windows INTEGER,
    candle_rows INTEGER,
    failed_products INTEGER,
    http_requests INTEGER,
    retries INTEGER
);

-- OSINT coverage is independent of Coinbase's product/candle watermarks.
CREATE TABLE IF NOT EXISTS osint_state (
    source VARCHAR NOT NULL,
    dataset VARCHAR NOT NULL,
    next_start DATE NOT NULL,
    last_updated TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source, dataset)
);
CREATE TABLE IF NOT EXISTS osint_runs (
    run_id VARCHAR PRIMARY KEY,
    source VARCHAR NOT NULL,
    dataset VARCHAR NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    mode VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    windows BIGINT,
    fetched_rows BIGINT,
    new_versions BIGINT
);

CREATE TABLE IF NOT EXISTS osint_coverage (
    source VARCHAR,
    dataset VARCHAR,
    first_date DATE,
    last_date DATE,
    PRIMARY KEY (source, dataset)
);

CREATE OR REPLACE VIEW osint_health AS
WITH runs AS (
    SELECT source, dataset, arg_max(status, started_at) AS latest_status,
           max(finished_at) FILTER (WHERE status = 'completed') AS last_success
    FROM osint_runs GROUP BY source, dataset
)
SELECT runs.*, first_date, last_date, current_date - last_date AS age_days, next_start
FROM runs LEFT JOIN osint_coverage USING (source, dataset)
LEFT JOIN osint_state USING (source, dataset);
