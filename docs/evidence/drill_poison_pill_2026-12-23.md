# Drill: undecodable messages in the live topic

`make drill-poison-pill`, 2026-12-23 09:34:30 UTC

09:34:30 UTC · Three bad messages sent to the live topic: no magic byte, unknown schema id, valid header, broken body

```
md.trades.v1/0@5141118 b'csl-drill: plain text' error=None
md.trades.v1/0@5141119 b'\x00\x00\x0fB?csl-drill: unknown schema' error=None
md.trades.v1/0@5141120 b'\x00\x00\x00\x00\x01csl-drill: broken body' error=None
```

09:35:10 UTC · Waiting until gold is final up to 09:37

09:40:26 UTC · Proof, attempt 1:

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.quality.drill_proof --from 2026-12-23T09:31 --to 2026-12-23T09:37 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
drill-proof 2026-12-23 09:31 .. 09:37 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 28,524 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 113,136 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 28,537 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 28,537 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 90 symbol-minutes, 28,537 trades
OK   ClickHouse md.trades FINAL = silver: 90 symbol-minutes, 28,537 trades
6/6 checks passed
```

09:40:40 UTC · Dead-letter topic: where each message came from; none of them can be sent back

```
$ uv run python -m csl.batch.dlq_redrive --stage spark 2>&1
9  skipped: still cannot be decoded
dry run; add --apply (make dlq-redrive APPLY=1) to send
```

09:40:46 UTC · ClickHouse put them aside too

```
SELECT topic, partition, offset, substring(error, 1, 90) FROM md.kafka_errors WHERE position(raw_message, 'csl-drill') > 0 ORDER BY offset DESC LIMIT 3

md.trades.v1	0	5141120	avro::Exception: Cannot have negative length: -50
md.trades.v1	0	5141119	Received error from remote server /schemas/ids/999999. HTTP status code: 404 \'Not Found\',
md.trades.v1	0	5141118	Invalid magic byte before AvroConfluent schema identifier. Must be zero byte, found 99 ins
```

## Alerts during the drill

```
09:34:30  DQCheckFailed freshness_market_s: firing
09:34:30  DQCheckFailed freshness_slowest_symbol_s: firing
09:34:30  DQCheckFailed trade_id_gap_ratio: firing
09:35:10  DLQRateHigh: firing
09:35:30  DQCheckFailed freshness_market_s: resolved
09:35:30  DQCheckFailed freshness_slowest_symbol_s: resolved
09:39:11  VmMemoryLow: pending
09:40:12  DQCheckFailed trade_id_gap_ratio: resolved
09:40:17  DQCheckFailed trade_id_gap_ratio: firing
09:40:17  StreamingQueryDown: pending
09:40:17  TargetDown: pending
09:40:27  StreamingQueryDown: resolved
09:40:42  StreamingQueryDown: pending
09:40:42  VmMemoryLow: resolved
```

## Result

PASSED

## Notes (added after the run)

`StreamingQueryDown` pending at 09:40 has nothing to do with the bad messages: the memory of the Docker VM ran out (see `incident_vm_memory_2026-12-23.md`) and the driver was restarted. The dry run lists nine records because the drill was run three times: the first run lost its proof to the same memory problem, the second one coincided with a network outage of the laptop (09:00 to 09:24).
