# Drill: the producer loses its network

`make drill-ws-chaos`, 2026-12-23 08:54:46 UTC

```
$ curl -s localhost:8000/metrics | grep '^producer_missing_trades_total' | awk '{s+=$2} END {print s+0, "missing trades"}'
512 missing trades
```

```
$ docker network disconnect csl_default csl-producer-1
```

08:54:46 UTC · The producer has no network for 30 s: neither Binance nor Kafka

```
$ docker network connect --alias producer csl_default csl-producer-1
```

08:55:16 UTC · Waiting until gold is final up to 08:57

08:58:33 UTC · Proof, attempt 1:

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.quality.drill_proof --from 2026-12-23T08:51 --to 2026-12-23T08:57 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
drill-proof 2026-12-23 08:51 .. 08:57 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 25,685 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 98,014 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 25,685 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 25,685 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 87 symbol-minutes, 25,685 trades
OK   ClickHouse md.trades FINAL = silver: 87 symbol-minutes, 25,685 trades
6/6 checks passed
```

08:58:47 UTC · What the producer did

```
$ docker logs csl-producer-1 --since 2026-12-23T08:54:46Z 2>&1 | grep -E '"event": "ws_' | cut -c1-230
{"logger_name": "csl.producer.ws", "session": "shard-0/s2", "error": "sent 1011 (internal error) keepalive ping timeout; no close frame received", "event": "ws_connection_lost", "level": "warning", "timestamp": "2026-12-23T08:55:1
{"logger_name": "csl.producer.ws", "shard": "shard-0", "reason": "connection_lost", "lifetime_s": 2847.7, "event": "ws_session_ended", "level": "warning", "timestamp": "2026-12-23T08:55:16.012391Z"}
{"logger_name": "csl.producer.ws", "session": "shard-0/s3", "error": "gaierror(-3, 'Temporary failure in name resolution')", "event": "ws_connect_error", "level": "warning", "timestamp": "2026-12-23T08:55:16.015106Z"}
{"logger_name": "csl.producer.ws", "shard": "shard-0", "attempt": 1, "delay_s": 0.74, "event": "ws_backoff", "level": "info", "timestamp": "2026-12-23T08:55:16.015621Z"}
{"logger_name": "csl.producer.ws", "session": "shard-0/s4", "error": "gaierror(-3, 'Temporary failure in name resolution')", "event": "ws_connect_error", "level": "warning", "timestamp": "2026-12-23T08:55:16.762208Z"}
{"logger_name": "csl.producer.ws", "shard": "shard-0", "attempt": 2, "delay_s": 0.99, "event": "ws_backoff", "level": "info", "timestamp": "2026-12-23T08:55:16.762590Z"}
{"logger_name": "csl.producer.ws", "session": "shard-0/s5", "event": "ws_connected", "level": "info", "timestamp": "2026-12-23T08:55:18.792494Z"}
```

```
$ curl -s localhost:8000/metrics | grep '^producer_missing_trades_total' | awk '{s+=$2} END {print s+0, "missing trades"}'
1571 missing trades
```

## Alerts during the drill

```
08:54:46  BatchJobFailed: firing
08:54:46  DQCheckFailed freshness_market_s: firing
08:54:46  DQCheckFailed freshness_slowest_symbol_s: firing
08:54:46  DQCheckFailed trade_id_gap_ratio: firing
08:55:11  ProducerDisconnected: pending
08:55:42  ProducerDisconnected: resolved
```

## Result

PASSED

## Notes (added after the run)

The proof covers what reached Kafka: nothing of that was lost or doubled. What Binance sent during the 30 s never arrived. The producer counted the hole from the trade ids: 1571 - 512 = 1059 trades. The daily job fills them from the Binance dump of this day, which does not exist yet at the time of this drill. Quotes of the 30 s are lost for good.

`ProducerDisconnected` became pending and did not fire: it needs 60 s.
