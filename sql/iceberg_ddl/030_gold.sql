-- Gold: per-minute aggregates recomputed from silver (ADR 0008). Every row is keyed by
-- (symbol, window_start) and written by MERGE ... WHEN MATCHED UPDATE / NOT MATCHED INSERT, so
-- recomputing a window (late trade, replay, backfill) replaces it instead of adding a row.
-- is_final: the window ended before the event-time watermark (max trade_time - 30 s); once
-- true it stays true, and a later change to a final window counts as a revision (metric).

-- open/close = price of the first/last trade by (trade_time, trade_id), never first()/last().
-- volume and taker_buy_volume are base-asset quantities; quote_volume = sum(price * qty), exact;
-- vwap = quote_volume / volume rounded half-up to 8 decimals.
CREATE TABLE IF NOT EXISTS gold.ohlcv_1m (
  symbol            STRING         NOT NULL,
  window_start      TIMESTAMP      NOT NULL,
  window_end        TIMESTAMP      NOT NULL,
  open              DECIMAL(28,8)  NOT NULL,
  high              DECIMAL(28,8)  NOT NULL,
  low               DECIMAL(28,8)  NOT NULL,
  close             DECIMAL(28,8)  NOT NULL,
  volume            DECIMAL(38,8)  NOT NULL,
  quote_volume      DECIMAL(38,16) NOT NULL,
  vwap              DECIMAL(38,8)  NOT NULL,
  trade_count       BIGINT         NOT NULL,
  taker_buy_volume  DECIMAL(38,8)  NOT NULL,
  first_trade_id    BIGINT         NOT NULL,
  last_trade_id     BIGINT         NOT NULL,
  is_final          BOOLEAN        NOT NULL,
  updated_at        TIMESTAMP      NOT NULL
)
USING iceberg
PARTITIONED BY (days(window_start))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

-- Same columns, 5-minute windows, computed from silver trades directly (not from 1m candles),
-- so open/close ordering is decided on the trades themselves.
CREATE TABLE IF NOT EXISTS gold.ohlcv_5m (
  symbol            STRING         NOT NULL,
  window_start      TIMESTAMP      NOT NULL,
  window_end        TIMESTAMP      NOT NULL,
  open              DECIMAL(28,8)  NOT NULL,
  high              DECIMAL(28,8)  NOT NULL,
  low               DECIMAL(28,8)  NOT NULL,
  close             DECIMAL(28,8)  NOT NULL,
  volume            DECIMAL(38,8)  NOT NULL,
  quote_volume      DECIMAL(38,16) NOT NULL,
  vwap              DECIMAL(38,8)  NOT NULL,
  trade_count       BIGINT         NOT NULL,
  taker_buy_volume  DECIMAL(38,8)  NOT NULL,
  first_trade_id    BIGINT         NOT NULL,
  last_trade_id     BIGINT         NOT NULL,
  is_final          BOOLEAN        NOT NULL,
  updated_at        TIMESTAMP      NOT NULL
)
USING iceberg
PARTITIONED BY (days(window_start))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

-- Quote windows use ingest_ts (spot bookTicker has no exchange time, ADR 0005).
-- last_mid = mid of the last update in the window by (ingest_ts, update_id).
CREATE TABLE IF NOT EXISTS gold.spread_1m (
  symbol            STRING         NOT NULL,
  window_start      TIMESTAMP      NOT NULL,
  window_end        TIMESTAMP      NOT NULL,
  avg_spread_bps    DECIMAL(18,6)  NOT NULL,
  min_spread_bps    DECIMAL(18,6)  NOT NULL,
  max_spread_bps    DECIMAL(18,6)  NOT NULL,
  avg_spread        DECIMAL(29,8)  NOT NULL,
  update_count      BIGINT         NOT NULL,
  last_mid          DECIMAL(31,10) NOT NULL,
  is_final          BOOLEAN        NOT NULL,
  updated_at        TIMESTAMP      NOT NULL
)
USING iceberg
PARTITIONED BY (days(window_start))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);

-- One row per evaluated final 1m candle. Statistics are DOUBLE: they are scores, not money.
-- A NULL score means not enough history (fewer than the minimum number of prior candles).
CREATE TABLE IF NOT EXISTS gold.anomalies_1m (
  symbol             STRING         NOT NULL,
  window_start       TIMESTAMP      NOT NULL,
  close              DECIMAL(28,8)  NOT NULL,
  log_return         DOUBLE,
  return_z           DOUBLE,
  volume             DECIMAL(38,8)  NOT NULL,
  median_volume      DOUBLE,
  volume_ratio       DOUBLE,
  spread_bps         DOUBLE,
  spread_p99_bps     DOUBLE,
  history_candles    INT            NOT NULL,
  is_price_anomaly   BOOLEAN        NOT NULL,
  is_volume_anomaly  BOOLEAN        NOT NULL,
  is_spread_anomaly  BOOLEAN        NOT NULL,
  is_anomaly         BOOLEAN        NOT NULL,
  updated_at         TIMESTAMP      NOT NULL
)
USING iceberg
PARTITIONED BY (days(window_start))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '50'
);
