# Drill: the Kafka broker restarts

`make drill-broker-restart`, 2026-12-23 08:45:53 UTC

```
$ time docker restart csl-redpanda-1
csl-redpanda-1

real	0m2.134s
user	0m0.008s
sys	0m0.008s
```

08:46:01 UTC · Broker is healthy again

08:46:01 UTC · Waiting until gold is final up to 08:48

08:49:37 UTC · Proof, attempt 1:

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.quality.drill_proof --from 2026-12-23T08:42 --to 2026-12-23T08:48 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
drill-proof 2026-12-23 08:42 .. 08:48 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 23,538 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 95,352 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 23,539 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 23,539 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 85 symbol-minutes, 23,539 trades
OK   ClickHouse md.trades FINAL = silver: 85 symbol-minutes, 23,539 trades
6/6 checks passed
```

08:49:52 UTC · Producer: undelivered messages, queue, errors

```
$ curl -s localhost:8000/metrics | grep -E '^(producer_send_errors_total|producer_ws_connected|producer_queue_full_wait)'
producer_ws_connected 1.0
producer_queue_full_wait_seconds_total 0.0
producer_queue_full_wait_seconds_created 1.7980127904044454e+09
```

08:49:52 UTC · Spark: did the driver stop?

```
$ docker inspect -f 'restarts={{.RestartCount}} started={{.State.StartedAt}}' csl-spark-streaming-1
restarts=0 started=2026-12-23T08:42:11.42942813Z
```

```
$ docker logs csl-spark-streaming-1 --since 2026-12-23T08:45:53Z 2>&1 | grep -cE 'Disconnected|disconnected' || true
0
```

## Alerts during the drill

```
08:45:53  BatchJobFailed: firing
08:45:53  DQCheckFailed freshness_market_s: firing
08:45:53  DQCheckFailed freshness_slowest_symbol_s: firing
08:45:53  DQCheckFailed trade_id_gap_ratio: firing
```

## Result

PASSED
