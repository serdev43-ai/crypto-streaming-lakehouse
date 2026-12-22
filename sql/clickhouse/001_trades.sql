-- Raw trades straight from Kafka: ClickHouse consumes md.trades.v1 itself (own consumer group),
-- independent of Spark, so the serving layer has the freshest ticks (ADR 0009).
-- AvroConfluent reads the schema id from each message and fetches it from the registry.
-- decimal(28,8) bytes -> Decimal(28,8); timestamp-millis -> DateTime64(3).
CREATE TABLE IF NOT EXISTS md.trades_queue (
    symbol          String,
    trade_id        Int64,
    price           Decimal(28, 8),
    qty             Decimal(28, 8),
    trade_time      DateTime64(3, 'UTC'),
    event_time      Nullable(DateTime64(3, 'UTC')),
    buyer_is_maker  Bool,
    ingest_ts       DateTime64(3, 'UTC'),
    producer_id     String,
    source          String,
    schema_version  Int32
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'md.trades.v1',
    -- One group per table: two tables sharing a group with different topics rebalance
    -- each other endlessly (seen live: group stuck in PreparingRebalance).
    kafka_group_name = 'ch-serving-trades',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://redpanda:8081',
    kafka_num_consumers = 1,
    -- Default block = max_insert_block_size (~1M rows): catching up from offset 0 then hit
    -- the 768 MiB server limit. 64k rows per block keeps a block at a few MiB.
    kafka_max_block_size = 65536,
    -- Flush every 2 s: a part per flush is fine at ~300 trades/s, and it bounds latency.
    kafka_flush_interval_ms = 2000,
    kafka_handle_error_mode = 'stream';

-- One row per (symbol, trade_id) after merges: the producer may resend a trade after a
-- reconnect, and a replay from offset 0 re-inserts everything. Readers use FINAL.
CREATE TABLE IF NOT EXISTS md.trades (
    symbol           LowCardinality(String),
    trade_id         Int64,
    price            Decimal(28, 8),
    qty              Decimal(28, 8),
    trade_time       DateTime64(3, 'UTC'),
    event_time       Nullable(DateTime64(3, 'UTC')),
    buyer_is_maker   Bool,
    ingest_ts        DateTime64(3, 'UTC'),
    producer_id      LowCardinality(String),
    source           LowCardinality(String),
    kafka_partition  UInt64,
    kafka_offset     UInt64,
    -- When the row reached ClickHouse: ch_inserted_at - trade_time is the serving latency.
    ch_inserted_at   DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingest_ts)
PARTITION BY toYYYYMMDD(trade_time)
ORDER BY (symbol, trade_id)
-- 3 days, not 30: host disk is tight; Iceberg silver is the long-term copy.
TTL toDateTime(trade_time) + INTERVAL 3 DAY
-- The Kafka offset is committed right after the insert, so the insert must be on disk first:
-- without fsync a power loss on 2026-12-21 lost the last ~3 s of rows, offsets committed.
-- One small part per 2 s flush, so the cost is small.
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1,
         min_compressed_bytes_to_fsync_after_merge = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.trades_mv TO md.trades AS
SELECT
    symbol, trade_id, price, qty, trade_time, event_time, buyer_is_maker, ingest_ts,
    producer_id, source,
    _partition AS kafka_partition,
    _offset AS kafka_offset,
    now64(3) AS ch_inserted_at
FROM md.trades_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.trades_errors_mv TO md.kafka_errors AS
SELECT
    'md.trades.v1' AS topic,
    _partition AS partition,
    _offset AS offset,
    _raw_message AS raw_message,
    _error AS error
FROM md.trades_queue
WHERE length(_error) > 0;
