# Consumer lag is high

**Impact.** Dashboards show old data. Loss is possible only when the lag reaches the retention of the topic: 256 MiB per partition, about 4 hours on the busiest one.

## Symptoms
- `ConsumerLagHigh`: more than 50 000 messages for 5 minutes. `EventTimeDelayHigh`: windows close more than 150 s late.
- Pipeline Health: "Kafka lag by consumer", "Micro-batch duration".

## Diagnosis
Is it growing or being worked off?
```bash
curl -s localhost:9090/api/v1/query --data-urlencode 'query=csl:kafka_lag_messages'
```
```bash
docker exec csl-redpanda-1 rpk group list
```

| What you see | Cause |
|---|---|
| Lag falls | The consumer was down and is catching up. A restart after 2.5 minutes needs one or two batches |
| Spark lag grows, batches take longer than 10 s | Too little CPU or memory, or many small files: `make maintain` |
| Only `ch-serving-*` grows | ClickHouse: look for an exception below |
| Everything is slow | The Docker VM is short of memory: [host_resources](host_resources.md) |

```bash
make ch q="SELECT table, num_messages_read, last_poll_time, exceptions.text[-1] AS last_error FROM system.kafka_consumers"
```

## Fix
1. Stop what competes for memory: `docker stop csl-batch-1 csl-grafana-1`. Never start a second Spark job while the stream catches up.
2. A large backlog is read in portions of `SPARK_MAX_OFFSETS_PER_TRIGGER` messages. Do not raise it on this machine: bigger batches need more heap.
3. If the lag gets close to the retention, make the topic keep more. This is safe while disk is free:
```bash
docker exec csl-redpanda-1 rpk topic alter-config md.trades.v1 --set retention.bytes=536870912
```

A range that fell out of Kafka: trades from the dump ([backfill](backfill.md)), quotes are lost.

## Verification
The lag returns to a few thousand, and `make drill-proof` over the affected minutes shows no hole in the offsets.
