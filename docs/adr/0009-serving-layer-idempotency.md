# 0009 — ClickHouse serving: two feeds, both safe to replay

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
Dashboards need the latest ticks within seconds and candles that equal the lakehouse. Every component upstream is at-least-once at some point (producer retries, Kafka replays, Spark batch retries), so ClickHouse will see duplicates.

## Considered options
1. An `AggregatingMergeTree` materialized view that builds candles from the Kafka stream.
2. Spark writes everything.
3. ClickHouse reads raw ticks from Kafka itself, and Spark writes the finished gold rows.

## Decision outcome
Option 3.

- **Raw ticks:** Kafka engine (`AvroConfluent`) → `md.trades`, `ReplacingMergeTree(ingest_ts)` ordered by `(symbol, trade_id)`. Reading a message twice leaves one row.
- **Gold copies:** `ReplacingMergeTree(updated_at)` ordered by `(symbol, window_start)`. Spark inserts before the Iceberg MERGE, in the same `foreachBatch` (changed in Phase 7, see below). A retried or revised window is a newer version of the same row.
- Readers use `FINAL`, because merges happen at some later time.
- `md.ohlcv_1m_live` is a plain view over `md.trades FINAL` for the last two hours: provisional candles before gold is final.

Option 1 was rejected because a materialized view aggregates on insert, before deduplication. A replay would add the same volume twice, and nothing could undo it. Option 2 adds the Spark micro-batches to the latency of raw ticks.

The two feeds are also a test of each other. `make verify-serving` compares trades per minute counted by ClickHouse from Kafka with the count that went through Spark bronze → silver → gold. This comparison found the stale-cache bug in ADR 0008.

## Findings
- Two Kafka tables in one consumer group with different topics rebalanced each other endlessly. Each table has its own group.
- The default block is about 1 M rows. Catch-up from offset 0 hit the 768 MiB server limit; `kafka_max_block_size = 65536` fixed it.
- `background_pool_size = 4` stops the server from starting: `number_of_free_entries_in_pool_to_execute_mutation` (20) must not exceed twice the pool size. The default is kept.
- **Power loss on 2026-12-21.** The host went down at 15:53 UTC. Two defaults trade durability for speed, and both lost data:
  - ClickHouse does not fsync inserts, but the Kafka offsets were already committed. 1 572 rows were missing: one hole per partition, the only holes in 8.9 M rows. The two Kafka-fed tables now use `fsync_after_insert` and `fsync_part_directory`.
  - Redpanda in `dev-container` mode has `write.caching=true`, so `acks=all` returned before fsync. The log tail was lost and its offsets were given to new messages. The topics now set `write.caching=false`.
  - `make ch-replay SINCE=…` moved the group back and read the range again. After it both paths agreed on every minute.
- **Disk failure on 2026-12-22.** One merged part of `md.quotes` and two of `md.quotes_latest` were broken: `fsync_after_insert` covers inserts, not merges. The Kafka-fed tables now also set `min_compressed_bytes_to_fsync_after_merge = 1`. No rows were lost: quotes per hour of that day are equal in ClickHouse and in silver.

## Changed in Phase 7: ClickHouse first, Iceberg second
The insert used to run after the MERGE, on the assumption that a retried batch writes the same rows again. That is true for windows with new rows, but not for windows a batch only closes, nor for anomaly rows: both are chosen by what Iceberg says is still open. On 2026-12-23 the driver was killed twice between the two writes. The retry found the minute final already and never sent it: 30 one-minute candles and one five-minute candle stayed open in ClickHouse, while Iceberg was right. 15 spread rows and 15 anomaly rows were missing in the same way since the disk failure of 2026-12-22.

Now the copy that tolerates repeats is written first and the one that decides what is left to do is written last. A batch that dies in between sends the same rows again, as a newer version. The price: for a moment ClickHouse can show a candle that Iceberg does not have yet.

`make verify-serving` compared one of the four gold tables. It compares all of them now, and leaves out trades that came from a dump and never passed through Kafka.

## Consequences
- `FINAL` costs CPU at read time; fine for 15 symbols and a 3-day TTL.
- `md.quotes` is a plain `MergeTree` without deduplication, so it must not be replayed. It is used for display only; exact quotes are in Iceberg.
- Trades the producer had sent but Redpanda had not flushed before the power loss cannot be recovered from Kafka. The backfill from `data.binance.vision` closes such gaps in Iceberg (ADR 0010); `md.trades` keeps them.
