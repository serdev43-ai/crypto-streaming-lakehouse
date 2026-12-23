-- Gold copies written by the Spark gold job before each Iceberg MERGE (csl.serving.clickhouse).
-- A window is re-sent whenever it is recomputed (late trade, retry, reaggregate), each time
-- with a newer updated_at; ReplacingMergeTree(updated_at) keeps the newest after merges.
-- Readers use FINAL (or argMax by updated_at) until the merge has happened. ADR 0009.
CREATE TABLE IF NOT EXISTS md.ohlcv_1m (
    symbol            LowCardinality(String),
    window_start      DateTime('UTC'),
    window_end        DateTime('UTC'),
    open              Decimal(28, 8),
    high              Decimal(28, 8),
    low               Decimal(28, 8),
    close             Decimal(28, 8),
    volume            Decimal(38, 8),
    quote_volume      Decimal(38, 16),
    vwap              Decimal(38, 8),
    trade_count       Int64,
    taker_buy_volume  Decimal(38, 8),
    first_trade_id    Int64,
    last_trade_id     Int64,
    is_final          Bool,
    updated_at        DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_start);

CREATE TABLE IF NOT EXISTS md.ohlcv_5m AS md.ohlcv_1m
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_start);

CREATE TABLE IF NOT EXISTS md.spread_1m (
    symbol          LowCardinality(String),
    window_start    DateTime('UTC'),
    window_end      DateTime('UTC'),
    avg_spread_bps  Decimal(18, 6),
    min_spread_bps  Decimal(18, 6),
    max_spread_bps  Decimal(18, 6),
    avg_spread      Decimal(29, 8),
    update_count    Int64,
    last_mid        Decimal(31, 10),
    is_final        Bool,
    updated_at      DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_start);

CREATE TABLE IF NOT EXISTS md.anomalies_1m (
    symbol             LowCardinality(String),
    window_start       DateTime('UTC'),
    close              Decimal(28, 8),
    log_return         Nullable(Float64),
    return_z           Nullable(Float64),
    volume             Decimal(38, 8),
    median_volume      Nullable(Float64),
    volume_ratio       Nullable(Float64),
    spread_bps         Nullable(Float64),
    spread_p99_bps     Nullable(Float64),
    history_candles    Int32,
    is_price_anomaly   Bool,
    is_volume_anomaly  Bool,
    is_spread_anomaly  Bool,
    is_anomaly         Bool,
    updated_at         DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_start);
