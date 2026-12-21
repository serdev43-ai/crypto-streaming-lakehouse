-- Provisional candles for the last two hours, computed on read from raw trades. The current
-- minute shows up here seconds after the trade, long before Spark gold finalises it.
-- open/close use the same ordering as gold: (trade_time, trade_id). A plain view, not an
-- aggregating materialized view: an MV over the Kafka stream would count replayed messages
-- twice, while this reads deduplicated md.trades FINAL (ADR 0009).
CREATE VIEW IF NOT EXISTS md.ohlcv_1m_live AS
SELECT
    symbol,
    toStartOfMinute(trade_time) AS window_start,
    argMin(price, (trade_time, trade_id)) AS open,
    max(price) AS high,
    min(price) AS low,
    argMax(price, (trade_time, trade_id)) AS close,
    sum(qty) AS volume,
    count() AS trade_count,
    max(ch_inserted_at) AS last_inserted_at
FROM md.trades FINAL
WHERE trade_time >= now() - INTERVAL 2 HOUR
GROUP BY symbol, window_start;
