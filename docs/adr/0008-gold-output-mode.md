# 0008 — Gold recomputes touched windows and MERGEs them, no stateful aggregation

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
Gold holds 1m and 5m candles, 1m spreads and anomaly flags. The textbook way is a streaming aggregation with a watermark. In append mode it emits a window once and drops anything later than the watermark. In update mode it re-emits changed windows, but keeps every open window in a state store.

The driver has 2.5 GiB for six queries, late trades must not disappear silently, and the same logic is needed for a batch job (backfill, replay).

## Decision outcome
A micro-batch of new silver rows is used only to find out **which** `(symbol, window)` pairs changed. Those windows are recomputed from the silver table and upserted with `MERGE … WHEN MATCHED UPDATE … WHEN NOT MATCHED INSERT`, every 30 s.

- No state store. The source of truth is silver.
- A late trade recomputes its window instead of being dropped.
- Replaying a batch writes the same values again.
- `make reaggregate FROM=… TO=…` calls the same functions for a time range.
- `open` / `close` are `min_by` / `max_by(price, (trade_time, trade_id))`. `first` / `last` depend on row order and would be wrong after a shuffle.

**Finality.** `is_final` means `window_end <= max(trade_time in the batch) − LATE_THRESHOLD_S (30 s)`. It never goes back to false. If a final window changes later, `gold_final_window_revisions_total` grows, so late data is visible and not lost.

**Anomalies** are plain Python on the driver over the last 30 final candles and 60 spread minutes: return z-score > 3, volume > 5 × median, spread above the trailing p99.

## What the live run corrected
The unit and Spark tests passed; comparing with real data found three problems.

1. **Windows never became final.** The batch with a minute's last trade ends before `window_end + 30 s`, so its own watermark cannot close the window, and nothing touches the window again. Each batch now also closes open windows behind the watermark. The first batch after the fix closed 3 127.
2. **Gold lost trades.** Each streaming query runs in a cloned Spark session, and each clone has its own Iceberg table cache. Gold recomputed windows from stale `silver.trades` metadata. The catalog now has `cache-enabled=false`, at the cost of one small REST call per table read. Rebuilding the affected 25 hours changed 5 477 final windows.
3. **MERGE could not be planned** when its source view read Iceberg tables itself (`No plan for TableReference`, Spark 4.1). The recomputed rows are collected first (tens per batch) and the MERGE source is built from them.

## Changed in Phase 5
- The batch jobs write gold too. Iceberg rejects the later of two overlapping MERGE commits. A rejected commit wrote nothing, so the statement is run again, up to four times (`merge_with_retry`).
- The gold stream ignores silver rows with `source = 'dump'`; the backfill rebuilds gold for its own range (ADR 0010).

## Consequences
- A batch reads silver again for the touched windows. Iceberg prunes by symbol and time, and a gold trades batch took 3.0 s on average (19 batches, 2026-12-22).
- Rows go through the driver, so the reaggregation job works hour by hour.
- An anomaly row is not recomputed when its candle is revised later. Candles that become final more than 1 h behind the watermark (after a long outage) are not scored.
- The anomaly rules are noisy while history is short: with 10–20 spread minutes the p99 is almost the maximum, so each new maximum is flagged. In the first 25 minutes of this run 44 of 390 candles were flagged.
- MERGE every 30 s adds snapshots. The driver expires them hourly: at ~4 900 snapshots per table the catalog's Postgres was OOM-killed.
