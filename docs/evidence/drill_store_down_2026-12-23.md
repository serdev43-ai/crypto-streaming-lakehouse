# Drill: object storage is down for a minute

`make drill-store-down`, 2026-12-23 08:50:10 UTC

```
$ docker inspect -f 'restarts={{.RestartCount}} started={{.State.StartedAt}}' csl-spark-streaming-1
restarts=0 started=2026-12-23T08:42:11.42942813Z
```

```
$ docker stop csl-garage-1
csl-garage-1
```

```
$ docker start csl-garage-1
csl-garage-1
```

08:51:13 UTC · Storage is back

08:51:13 UTC · Waiting until gold is final up to 08:53

08:54:34 UTC · Proof, attempt 1:

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.quality.drill_proof --from 2026-12-23T08:47 --to 2026-12-23T08:53 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
drill-proof 2026-12-23 08:47 .. 08:53 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 33,411 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 129,192 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 33,411 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 33,411 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 87 symbol-minutes, 33,411 trades
OK   ClickHouse md.trades FINAL = silver: 87 symbol-minutes, 33,411 trades
6/6 checks passed
```

08:54:44 UTC · Did the driver survive, or did Docker restart it?

```
$ docker inspect -f 'restarts={{.RestartCount}} started={{.State.StartedAt}}' csl-spark-streaming-1
restarts=1 started=2026-12-23T08:50:19.233962842Z
```

```
$ docker logs csl-spark-streaming-1 --since 2026-12-23T08:50:10Z 2>&1 | grep -E '"event": "' | grep -vE 'batch_done|"level": "debug"' | cut -c1-240
{"logger_name": "csl.streaming.gold", "batch_id": 2353, "windows_1m": 15, "closed": 15, "revisions": 0, "watermark_us": 1798015989905000, "event": "gold_quotes_batch", "level": "info", "timestamp": "2026-12-23T08:54:01.173599Z"}
{"logger_name": "csl.streaming.gold", "batch_id": 2299, "windows_1m": 15, "windows_5m": 15, "closed": 15, "revisions": 0, "anomalies": 14, "watermark_us": 1798015989671000, "event": "gold_trades_batch", "level": "info", "timestamp": "2026-1
{"logger_name": "csl.streaming.silver", "query": "silver_trades", "batch_id": 14276, "valid": 180, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:10.672680Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_quotes", "batch_id": 14207, "valid": 1847, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:10.749104Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_trades", "batch_id": 14277, "valid": 507, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:20.598055Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_quotes", "batch_id": 14208, "valid": 3128, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:20.682093Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_trades", "batch_id": 14278, "valid": 918, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:30.758649Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_quotes", "batch_id": 14209, "valid": 3067, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:30.855936Z"}
{"logger_name": "csl.streaming.gold", "batch_id": 2354, "windows_1m": 30, "closed": 0, "revisions": 0, "watermark_us": 1798016019987000, "event": "gold_quotes_batch", "level": "info", "timestamp": "2026-12-23T08:54:31.120694Z"}
{"logger_name": "csl.streaming.gold", "batch_id": 2300, "windows_1m": 26, "windows_5m": 14, "closed": 0, "revisions": 0, "anomalies": 0, "watermark_us": 1798016019733000, "event": "gold_trades_batch", "level": "info", "timestamp": "2026-12-
{"logger_name": "csl.streaming.silver", "query": "silver_trades", "batch_id": 14279, "valid": 341, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:40.795064Z"}
{"logger_name": "csl.streaming.silver", "query": "silver_quotes", "batch_id": 14210, "valid": 1701, "rejected": 0, "dlq": 0, "event": "silver_batch", "level": "info", "timestamp": "2026-12-23T08:54:40.845264Z"}
```

## Alerts during the drill

```
08:50:10  BatchJobFailed: firing
08:50:10  DQCheckFailed freshness_market_s: firing
08:50:10  DQCheckFailed freshness_slowest_symbol_s: firing
08:50:10  DQCheckFailed trade_id_gap_ratio: firing
08:50:40  TargetDown: pending
08:50:45  StreamingQueryDown: pending
08:51:00  StreamingQueryDown: resolved
08:51:40  TargetDown: resolved
```

## Result

PASSED

## Notes (added after the run)

The log filter above showed ordinary batches only. The events that matter, from the same log:

```
$ docker logs csl-spark-streaming-1 --since 2026-12-23T08:50:10Z --until 2026-12-23T08:54:44Z 2>&1 | grep -E '"event": "(query_failed|queries_started|stopped|torn_batch)' | sed -E 's/"error": .*"event"/"error": "...", "event"/'
{"logger_name": "__main__", "query": "silver_trades", "error": "...", "event": "query_failed", "level": "error", "timestamp": "2026-12-23T08:50:18.172943Z"}
{"logger_name": "__main__", "query": "silver_quotes", "error": "...", "event": "query_failed", "level": "error", "timestamp": "2026-12-23T08:50:18.313447Z"}
{"logger_name": "__main__", "exit_code": 1, "event": "stopped", "level": "info", "timestamp": "2026-12-23T08:50:18.727904Z"}
{"logger_name": "__main__", "queries": ["bronze_trades", "bronze_quotes", "silver_trades", "silver_quotes", "gold_trades", "gold_quotes"], "event": "queries_started", "level": "info", "timestamp": "2026-12-23T08:51:19.647871Z"}
```

The driver did not survive: a query failed on a file it could not write, and the driver stopped 8 s after the storage did. Docker restarted it at once, it waited for the storage while starting, and all queries were running again at 08:51:19, 6 s after the storage came back. No manual step. `StreamingQueryDown` did not fire, because the gap was shorter than its limit.
