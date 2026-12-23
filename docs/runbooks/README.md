# Runbooks

One page per kind of failure. Every alert links to its page (`runbook_url` in `compose/prometheus/rules/alerts.yml`). Same order on every page: symptoms, alert and panel, diagnosis, fix, verification. Times are UTC.

| Alert | Runbook |
|---|---|
| ProducerDisconnected, NoTradesForSymbol | [producer_disconnected](producer_disconnected.md) |
| StreamingQueryDown | [streaming_query_failed](streaming_query_failed.md) |
| ConsumerLagHigh, EventTimeDelayHigh | [consumer_lag_high](consumer_lag_high.md) |
| DLQRateHigh | [dlq_triage](dlq_triage.md) |
| DQCheckFailed, DQCheckStale, BatchJobFailed | [backfill](backfill.md) |
| HostDiskLow, HostDiskCritical, StorageDiskHigh, VmMemoryLow, TargetDown | [host_resources](host_resources.md) |
| none (planned work) | [schema_change](schema_change.md), [iceberg_maintenance](iceberg_maintenance.md) |

**After any incident**, prove the result over the minutes around it. Both ends are whole minutes, and gold must have passed the second one:

```bash
make drill-proof FROM=2026-12-23T07:59 TO=2026-12-23T08:09
```

Six checks: no hole and no repeat in the Kafka offsets of bronze (trades, quotes), every bronze trade in silver, no duplicate trade in silver, gold counts and ClickHouse counts equal to silver.

The drills (`make drills`) break these things on purpose; their transcripts are in `docs/evidence/drill_*.md`.
