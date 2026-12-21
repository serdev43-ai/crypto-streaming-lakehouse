-- Serving database. Every statement in sql/clickhouse is idempotent (IF NOT EXISTS), so the
-- files run on first start (docker-entrypoint-initdb.d) and again with `make ch-init`.
CREATE DATABASE IF NOT EXISTS md;

-- Rows the Kafka engines could not parse (kafka_handle_error_mode = 'stream'). Expected empty;
-- make verify-serving fails when it is not.
CREATE TABLE IF NOT EXISTS md.kafka_errors (
    topic        LowCardinality(String),
    partition    UInt64,
    offset       UInt64,
    raw_message  String,
    error        String,
    seen_at      DateTime('UTC') DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (topic, seen_at)
TTL seen_at + INTERVAL 7 DAY;
