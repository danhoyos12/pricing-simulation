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
