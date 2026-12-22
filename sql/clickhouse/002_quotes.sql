-- Best bid/ask updates from Kafka (~1 100/s). Kept 1 day: the volume is 4x trades and the
-- dashboards need only the latest quote and recent spreads.
CREATE TABLE IF NOT EXISTS md.quotes_queue (
    symbol       String,
    update_id    Int64,
    bid_px       Decimal(28, 8),
    bid_qty      Decimal(28, 8),
    ask_px       Decimal(28, 8),
    ask_qty      Decimal(28, 8),
    ingest_ts    DateTime64(3, 'UTC'),
    producer_id  String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'md.quotes.v1',
    -- One group per table: two tables sharing a group with different topics rebalance
    -- each other endlessly (seen live: group stuck in PreparingRebalance).
    kafka_group_name = 'ch-serving-quotes',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://redpanda:8081',
    kafka_num_consumers = 1,
    -- Default block = max_insert_block_size (~1M rows): catching up from offset 0 then hit
    -- the 768 MiB server limit. 64k rows per block keeps a block at a few MiB.
    kafka_max_block_size = 65536,
    kafka_flush_interval_ms = 2000,
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS md.quotes (
    symbol           LowCardinality(String),
    update_id        Int64,
    bid_px           Decimal(28, 8),
    bid_qty          Decimal(28, 8),
    ask_px           Decimal(28, 8),
    ask_qty          Decimal(28, 8),
    -- Float: a display metric, not money. Exact spreads live in Iceberg silver.quotes.
    spread_bps       Float64,
    ingest_ts        DateTime64(3, 'UTC'),
    kafka_partition  UInt64,
    kafka_offset     UInt64,
    ch_inserted_at   DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ingest_ts)
ORDER BY (symbol, ingest_ts, update_id)
TTL toDateTime(ingest_ts) + INTERVAL 1 DAY
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1,
         min_compressed_bytes_to_fsync_after_merge = 1;  -- same reason as md.trades

-- Latest quote per symbol; ReplacingMergeTree keeps the newest ingest_ts after merges, and
-- readers use FINAL (15 rows).
CREATE TABLE IF NOT EXISTS md.quotes_latest (
    symbol      LowCardinality(String),
    update_id   Int64,
    bid_px      Decimal(28, 8),
    ask_px      Decimal(28, 8),
    spread_bps  Float64,
    ingest_ts   DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingest_ts)
ORDER BY symbol;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.quotes_mv TO md.quotes AS
SELECT
    symbol, update_id, bid_px, bid_qty, ask_px, ask_qty,
    (toFloat64(ask_px) - toFloat64(bid_px)) / ((toFloat64(ask_px) + toFloat64(bid_px)) / 2) * 10000
        AS spread_bps,
    ingest_ts,
    _partition AS kafka_partition,
    _offset AS kafka_offset,
    now64(3) AS ch_inserted_at
FROM md.quotes_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.quotes_latest_mv TO md.quotes_latest AS
SELECT
    symbol, update_id, bid_px, ask_px,
    (toFloat64(ask_px) - toFloat64(bid_px)) / ((toFloat64(ask_px) + toFloat64(bid_px)) / 2) * 10000
        AS spread_bps,
    ingest_ts
FROM md.quotes_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.quotes_errors_mv TO md.kafka_errors AS
SELECT
    'md.quotes.v1' AS topic,
    _partition AS partition,
    _offset AS offset,
    _raw_message AS raw_message,
    _error AS error
FROM md.quotes_queue
WHERE length(_error) > 0;
