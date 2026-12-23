# Drill: Spark is killed in the middle of a batch

`make drill-kill-spark`, 2026-12-23 08:39:31 UTC

08:39:32 UTC · Waiting for a running silver_trades batch (Spark UI REST API)

```
$ docker kill --signal KILL csl-spark-streaming-1
csl-spark-streaming-1
```

08:39:41 UTC · Killed while silver_trades was running batch = 14211

08:39:41 UTC · Newest planned and newest finished batch in the checkpoints

```
$ docker exec csl-batch-1 sh -c 'cd /data/checkpoints; for q in *; do echo "$q planned=$(ls $q/offsets | sort -n | tail -1) finished=$(ls $q/commits | sort -n | tail -1)"; done'
bronze_quotes planned=14402 finished=14402
bronze_trades planned=14344 finished=14343
gold_quotes planned=2329 finished=2329
gold_trades planned=2275 finished=2275
silver_quotes planned=14142 finished=14141
silver_trades planned=14211 finished=14210
```

08:39:41 UTC · Leaving Spark down for 150 s; the producer keeps writing to Kafka

```
$ docker start csl-spark-streaming-1
csl-spark-streaming-1
```

08:42:11 UTC · Waiting until gold is final up to 08:44

08:45:37 UTC · Proof, attempt 1:

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.quality.drill_proof --from 2026-12-23T08:36 --to 2026-12-23T08:44 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
drill-proof 2026-12-23 08:36 .. 08:44 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 45,436 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 178,898 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 45,444 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 45,444 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 116 symbol-minutes, 45,444 trades
OK   ClickHouse md.trades FINAL = silver: 116 symbol-minutes, 45,444 trades
6/6 checks passed
```

## Alerts during the drill

```
08:39:31  BatchJobFailed: firing
08:39:31  DQCheckFailed freshness_market_s: firing
08:39:31  DQCheckFailed freshness_slowest_symbol_s: firing
08:39:31  DQCheckFailed trade_id_gap_ratio: firing
08:40:16  StreamingQueryDown: pending
08:40:46  StreamingQueryDown: firing
08:42:46  StreamingQueryDown: resolved
08:43:01  EventTimeDelayHigh gold_trades: pending
08:43:47  EventTimeDelayHigh gold_trades: resolved
```

## Result

PASSED
