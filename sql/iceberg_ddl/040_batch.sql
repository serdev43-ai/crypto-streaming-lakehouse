-- Batch side (Phase 5): historical dumps, reconciliation and data-quality results.

-- Trades from data.binance.vision, one partition per file (symbol, UTC day). A file is loaded by
-- overwriting its partition, so loading it again after a crash leaves one copy.
CREATE TABLE IF NOT EXISTS bronze.trades_dump (
  dump_date       DATE,
  symbol          STRING,
  trade_id        BIGINT,
  price           DECIMAL(28,8),
  qty             DECIMAL(28,8),
  quote_qty       DECIMAL(38,16),
  trade_time      TIMESTAMP,
  buyer_is_maker  BOOLEAN,
  is_best_match   BOOLEAN,
  file_name       STRING,
  loaded_at       TIMESTAMP
)
USING iceberg
PARTITIONED BY (dump_date, symbol)
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.distribution-mode' = 'none'
);

-- One row per file that reached silver AND gold; written last, so a missing row means "redo".
CREATE TABLE IF NOT EXISTS bronze._backfill_manifest (
  symbol       STRING,
  dump_date    DATE,
  file_sha256  STRING,
  file_rows    BIGINT,
  silver_new   BIGINT,
  ingested_at  TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version' = '2');

-- gold.ohlcv_1m against the official 1m klines; one row per symbol, day and run.
CREATE TABLE IF NOT EXISTS gold.reconciliation_daily (
  run_ts            TIMESTAMP,
  day               DATE,
  symbol            STRING,
  minutes_official  INT,
  minutes_equal     INT,
  missing_window    INT,
  missing_trades    INT,
  unexplained       INT,
  trades_official   BIGINT,
  trades_gold       BIGINT,
  volume_official   DECIMAL(38,8),
  volume_gold       DECIMAL(38,8)
)
USING iceberg
TBLPROPERTIES ('format-version' = '2');

CREATE TABLE IF NOT EXISTS gold.dq_results (
  run_ts      TIMESTAMP,
  check_name  STRING,
  table_name  STRING,
  status      STRING,
  observed    DOUBLE,
  threshold   DOUBLE,
  detail      STRING
)
USING iceberg
PARTITIONED BY (days(run_ts))
TBLPROPERTIES ('format-version' = '2');
