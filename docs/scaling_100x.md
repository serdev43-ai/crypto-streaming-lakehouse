# What changes at 100 times the load

A thought experiment, not a test. The starting point was measured here; everything at 100× is multiplication. It stands for all ~400 USDT pairs plus order-book depth instead of 15 pairs with trades and best quotes.

| | Measured now | × 100 |
|---|---|---|
| Messages | about 1 400/s ([ADR 0014](adr/0014-aws-mirror.md)) | 140 000/s |
| Into Kafka | 190 GB/month, 0.07 MB/s | 19 TB/month, 7 MB/s |
| Producer | 0.2 of a core ([evidence](evidence/docker_stats_phase2_2026-12-18.txt)) | 20 cores |
| Objects written to S3 | 170 000/day | grows with commits and tables, not with messages |
| Hottest partition | 58 % of trades ([ADR 0005](adr/0005-redpanda-vs-kafka.md)) | the same share: the first real limit |

## In the order things would break

1. **The producer.** One Python process uses one core. It already splits streams into shards (`shard()`, 1 024 streams per connection), but all shards share the process. Change: 25–30 processes, each owning a fixed set of symbols, started by the orchestrator. The gap log moves from a local file to a compacted topic.
2. **The hot partition.** The key is the symbol, and Bitcoin alone is about half of all trades. More partitions do not split one key. Options: give the largest symbols their own partitions, or use `symbol + trade_id % n` as key. The second costs the order within a symbol; silver does not need it (it deduplicates by id), the producer's gap detection runs before Kafka, and candles sort by time and id anyway.
3. **One Spark driver on two cores.** Change: a cluster, one application per layer, so that a slow gold query cannot hold back bronze. More tasks need more partitions first: Spark reads one partition per task.
4. **Gold reads silver again for every touched minute.** That is what makes it simple and safe to repeat ([ADR 0008](adr/0008-gold-output-mode.md)). With 100 times the rows the same minutes are read every 30 s. Change: windowed aggregation with state in RocksDB for the live path, and today's recomputation kept as the hourly correction. This is the largest rewrite, and the reason not to do it earlier.
5. **Small files.** Compaction runs hourly in one container next to the stream. Change: a separate service (or the catalog's own, such as S3 Tables), triggered by file count. Longer triggers help more than faster compaction.
6. **Snapshots in the catalog.** Lakekeeper ran out of memory at about 2 800 snapshots per table with 256 MiB ([ADR 0006](adr/0006-object-store-and-catalog.md)). Fewer commits and expiry as part of the same service.
7. **ClickHouse.** 140 000 rows/s is not much for one server, but one server is one failure. Change: two replicas, then shards by symbol, so that `FINAL` still works on each shard alone.
8. **Kafka retention.** The laptop keeps about four hours of the hottest partition. At 7 MB/s a week is 4.4 TB before replication: tiered storage, with recent data on local disks.
9. **Schema registry and monitoring.** Both are single processes here. The registry needs replicas: without it nobody can decode a new schema id.

## What would stay
Avro with a registry, trade ids for finding gaps, bronze with the original bytes, MERGE on natural keys, the daily dump as the source of truth, and the proofs in `make drill-proof`. They depend on what the data means, not on how much of it there is.

## Where the money goes
Not into storage. Kafka traffic and compute grow with the messages, S3 requests with the number of commits ([cost.md](cost.md)). The first saving is again the trigger interval.
