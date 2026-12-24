# Interview notes

One page to read before talking about this project. Numbers are copied from [evidence](evidence/README.md).

## The architecture in five sentences
1. An async Python producer keeps one WebSocket to Binance for 15 pairs, finds gaps by trade id and writes Avro to Redpanda, keyed by symbol.
2. Spark Structured Streaming copies every record with its Kafka offset to Iceberg (bronze), deduplicates by natural key with MERGE (silver), and recomputes the touched minutes into candles, spreads and anomaly flags (gold).
3. ClickHouse reads the same topics itself for data that is a second old, and receives finished candles from Spark; the two paths check each other.
4. Batch jobs reuse the streaming code: replay from Kafka, backfill from Binance's daily files, compaction, quality checks, reconciliation.
5. Prometheus and Grafana watch it, and failure drills with SQL proofs show what happens when a part dies.

## The three hardest problems
**1. Two writes, one crash.** Gold went to Iceberg first and to ClickHouse second, with the argument that a retry writes the same rows again. It does not: windows that a batch only *closes* are chosen by what Iceberg says is still open. Spark was killed between the writes, the retry found nothing to close, and 31 candles stayed open in ClickHouse. The fix is the order: first the store that tolerates repeats, last the store that decides what is left to do. The check had compared one table of four; now it compares all ([ADR 0009](adr/0009-serving-layer-idempotency.md)).

**2. Checkpoints with zero bytes.** Spark renames checkpoint files into place without fsync. When the disk of the Docker VM failed, the newest ones came back empty and Spark refused to start. For silver and gold the batch is simply planned again, because MERGE is idempotent. Bronze appends, so the driver first asks the table which offsets it holds, and restores the checkpoint from there ([ADR 0011](adr/0011-small-files-and-snapshot-expiry.md)).

**3. Small files.** A commit every 10 s made about 50 000 files per bronze table in three days. The usual `expire_snapshots` procedure compares complete file lists and ran out of memory inside the streaming driver, taking two queries with it. Expiry now goes through Iceberg's Java API and keeps the snapshots the checkpoints point to; compaction runs hourly in its own process.

## Key numbers
| | | Source |
|---|---|---|
| Throughput in a two-minute demo | 11 226 trades and 56 262 quotes, about 560 events/s | [phase 6](evidence/phase6_observability_2026-12-22.txt) |
| Trades on 2026-12-22 | 10 876 765, all equal to Binance's count | [reconciliation](evidence/reconciliation_2026-12-22.md) |
| Exchange → ClickHouse | p50 1.20 s, p95 2.14 s | [latency](evidence/latency_2026-12-24.txt) |
| Exchange → silver | p50 16.1 s, p95 20.5 s | same |
| Minute closes → final candle | p95 60.6 s (30 s of that is allowed lateness) | same |
| Spark killed mid-batch | 45 444 trades checked, 0 lost, 0 doubled | [drill](evidence/drill_kill_spark_2026-12-23.md) |
| Compaction | 49 788 → 5 and 50 159 → 8 files | [maintenance](evidence/maintenance_2026-12-22.txt) |
| Memory of the stack | about 3.9 GiB, Spark 2.3 of it | [docker stats](evidence/docker_stats_v1_2026-12-24.txt) |

## Questions that will come
**Is it exactly-once?** Effectively, from Kafka on: offsets in the checkpoint, atomic commits, MERGE on keys. ClickHouse is at-least-once with deduplication on read. From the exchange to the producer it is at-most-once, and that is why gaps are detected and filled.

**Where is the watermark?** There is none in the Spark sense, because no query keeps state. Finality is computed from event time, and a late trade recomputes its minute.

**What would you do differently?** Longer triggers for Iceberg: ClickHouse already serves the fresh data, and commits are what makes files, snapshots and S3 requests expensive. And compare every table in the first version of a check, not one.

**What is weak here?** One instance of everything, no history of quotes, alerts that nobody receives, and Terraform that never met real AWS.
