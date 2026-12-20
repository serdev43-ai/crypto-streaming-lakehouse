-- Silver: validated, typed, deduplicated. Rows are only ever inserted by MERGE on the natural
-- key, so replaying any bronze range cannot create duplicates.

-- One row per (symbol, trade_id). quote_qty = price * qty, exact: inputs are capped at
-- DECIMAL(18,8) by the DQ rules, so the product fits DECIMAL(37,16) without rounding.
-- side = the taker's side (buyer_is_maker = true means the taker sold).
CREATE TABLE IF NOT EXISTS silver.trades (
  symbol            STRING        NOT NULL,
  trade_id          BIGINT        NOT NULL,
  price             DECIMAL(28,8) NOT NULL,
  qty               DECIMAL(28,8) NOT NULL,
  quote_qty         DECIMAL(38,16) NOT NULL,
  side              STRING        NOT NULL,
  buyer_is_maker    BOOLEAN       NOT NULL,
  trade_time        TIMESTAMP     NOT NULL,
  event_time        TIMESTAMP,
  ingest_ts         TIMESTAMP     NOT NULL,
  is_late           BOOLEAN       NOT NULL,
  source            STRING        NOT NULL,
  producer_id       STRING        NOT NULL,
  kafka_partition   INT           NOT NULL,
  kafka_offset      BIGINT        NOT NULL,
  silver_loaded_at  TIMESTAMP     NOT NULL
)
USING iceberg
PARTITIONED BY (days(trade_time))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

-- Sorting each write by symbol keeps per-file symbol ranges narrow, so the MERGE's lookup of
-- existing keys and later per-symbol reads skip most files.
-- ${catalog} is filled in by csl.streaming.ddl: Iceberg's ALTER ... WRITE ORDERED BY first tries
-- the leading name part as a catalog and logs a stack trace when it is a namespace.
ALTER TABLE ${catalog}.silver.trades WRITE ORDERED BY symbol, trade_id;

CREATE TABLE IF NOT EXISTS silver.trades_rejected (
  kafka_topic       STRING    NOT NULL,
  kafka_partition   INT       NOT NULL,
  kafka_offset      BIGINT    NOT NULL,
  symbol            STRING,
  trade_id          BIGINT,
  price             DECIMAL(28,8),
  qty               DECIMAL(28,8),
  trade_time        TIMESTAMP,
  ingest_ts         TIMESTAMP,
  reject_reason     STRING    NOT NULL,
  rejected_at       TIMESTAMP NOT NULL
)
USING iceberg
PARTITIONED BY (days(rejected_at))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- One row per (symbol, update_id). mid, spread and spread_bps are derived from the top of book.
CREATE TABLE IF NOT EXISTS silver.quotes (
  symbol            STRING        NOT NULL,
  update_id         BIGINT        NOT NULL,
  bid_px            DECIMAL(28,8) NOT NULL,
  bid_qty           DECIMAL(28,8) NOT NULL,
  ask_px            DECIMAL(28,8) NOT NULL,
  ask_qty           DECIMAL(28,8) NOT NULL,
  mid               DECIMAL(31,10) NOT NULL,
  spread            DECIMAL(29,8) NOT NULL,
  spread_bps        DECIMAL(18,6) NOT NULL,
  ingest_ts         TIMESTAMP     NOT NULL,
  producer_id       STRING        NOT NULL,
  kafka_partition   INT           NOT NULL,
  kafka_offset      BIGINT        NOT NULL,
  silver_loaded_at  TIMESTAMP     NOT NULL
)
USING iceberg
PARTITIONED BY (days(ingest_ts))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

ALTER TABLE ${catalog}.silver.quotes WRITE ORDERED BY symbol, update_id;

CREATE TABLE IF NOT EXISTS silver.quotes_rejected (
  kafka_topic       STRING    NOT NULL,
  kafka_partition   INT       NOT NULL,
  kafka_offset      BIGINT    NOT NULL,
  symbol            STRING,
  update_id         BIGINT,
  bid_px            DECIMAL(28,8),
  ask_px            DECIMAL(28,8),
  ingest_ts         TIMESTAMP,
  reject_reason     STRING    NOT NULL,
  rejected_at       TIMESTAMP NOT NULL
)
USING iceberg
PARTITIONED BY (days(rejected_at))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
