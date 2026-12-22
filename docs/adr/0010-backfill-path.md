# 0010 — Historical dumps go into bronze and silver directly, not through Kafka

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
The laptop sleeps, loses power and has had its Docker disk fail, so the live stream has holes. On 2026-12-21 `gold.ohlcv_1m` agreed with the official candles in 7 346 of 21 600 symbol-minutes (`docs/evidence/reconciliation_2026-12-21_before.md`). Binance publishes every trade of a finished day at `data.binance.vision`. How should those files enter the lakehouse?

## Considered options
1. Produce the dump rows to `md.trades.v1` and let the stream process them.
2. Load the files in batch: `bronze.trades_dump` → the same silver code → MERGE.

## Decision outcome
Option 2.

- One day of BTCUSDT was 3.9 M trades on 2026-12-21, about 100 B each in Kafka. That is more than the topic's 256 MiB per partition, so retention would delete part of the backfill, and of the live data next to it, before Spark read it.
- The dump carries the same trade id as the WebSocket. Silver's insert-only MERGE on `(symbol, trade_id)` therefore adds only what is missing; live rows are never touched.
- Rows pass the same DQ rules and enrichment as live trades. Only the 7-day age rule is lifted.

Order of work per file: checksum, `bronze.trades_dump` (partition overwrite), silver MERGE, gold re-aggregation, and last a row in `bronze._backfill_manifest`. A crash before the manifest row means the file is processed again, and every step can be repeated. A second run skips files whose sha256 is in the manifest.

Holes are found from the trade ids in silver, which are contiguous per symbol, not from the producer's gap log: after a restart the producer has nothing to compare its first id with.

## Consequences
- The gold stream skips rows with `source = 'dump'`. Otherwise one micro-batch holding yesterday's and today's trades would recompute every window in between. The backfill rebuilds gold for its own range.
- An insert-only MERGE commits as an append, so Iceberg does not detect two writers inserting the same key. Batch jobs therefore refuse a range the stream has not passed yet (`csl.batch.guard`).
- Dumps are not loaded into ClickHouse `md.trades`, which stays the live path. Recomputed candles are.
- Quotes have no public dumps. Holes in quotes stay.
- Files for a day appear about 02:40 UTC on the next day, so today's holes are closed tomorrow.
