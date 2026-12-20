-- Bronze: one row per Kafka record, append-only. Key = (kafka_topic, kafka_partition,
-- kafka_offset). Undecodable records are kept with decode_ok = false and raw_value set, so
-- nothing that reached Kafka is lost even if the schema registry or a payload is broken.
-- No NOT NULL constraints: bronze stores what arrived; checks happen in silver.
CREATE TABLE IF NOT EXISTS bronze.trades_raw (
  kafka_topic        STRING,
  kafka_partition    INT,
  kafka_offset       BIGINT,
  kafka_ts           TIMESTAMP,
  kafka_key          STRING,
  schema_id          INT,
  decode_ok          BOOLEAN,
  raw_value          BINARY,
  symbol             STRING,
  trade_id           BIGINT,
  price              DECIMAL(28,8),
  qty                DECIMAL(28,8),
  trade_time         TIMESTAMP,
  event_time         TIMESTAMP,
  buyer_is_maker     BOOLEAN,
  ingest_ts          TIMESTAMP,
  producer_id        STRING,
  source             STRING,
  schema_version     INT,
  bronze_ingested_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(trade_time))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.distribution-mode' = 'none',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

-- Spot bookTicker has no exchange timestamp: partition by our ingest time.
CREATE TABLE IF NOT EXISTS bronze.quotes_raw (
  kafka_topic        STRING,
  kafka_partition    INT,
  kafka_offset       BIGINT,
  kafka_ts           TIMESTAMP,
  kafka_key          STRING,
  schema_id          INT,
  decode_ok          BOOLEAN,
  raw_value          BINARY,
  symbol             STRING,
  update_id          BIGINT,
  bid_px             DECIMAL(28,8),
  bid_qty            DECIMAL(28,8),
  ask_px             DECIMAL(28,8),
  ask_qty            DECIMAL(28,8),
  ingest_ts          TIMESTAMP,
  producer_id        STRING,
  bronze_ingested_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(ingest_ts))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.distribution-mode' = 'none',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);
