# 0007 — Silver reads bronze, checkpoints on a local volume, MERGE for dedup

- Status: accepted
- Date: 2026-12-19

## Context and problem statement
Phase 3 runs four streaming queries in one Spark driver: Kafka → bronze for trades and quotes, and bronze → silver for both. Three questions needed an answer:

1. Where silver reads from: Kafka again, or the bronze Iceberg table.
2. Where checkpoints live: in S3 (Garage) or on a local volume.
3. How silver stays free of duplicates. Binance can send a trade twice after a reconnect, the producer is at-least-once (ADR 0004), and a replay or restart re-reads offsets.

Constraints: Kafka retention is hours, not days (byte retention is set by the hottest partition, about 4 h at 256 MiB, ADR 0005). The laptop has a 7.65 GiB Docker VM and little free disk.

## Decision outcome

### Silver reads bronze incrementally, not Kafka
Silver is a streaming read of the bronze Iceberg table, and each micro-batch is one new bronze snapshot. Bronze keeps every record, including the ones that did not decode. So silver can be rebuilt from bronze long after Kafka has dropped those offsets, and a silver bug never needs a Kafka replay. Bronze is append-only, so the read sets `streaming-skip-delete-snapshots` and `streaming-skip-overwrite-snapshots` for the maintenance jobs in Phase 5.

### Checkpoints on a named Docker volume
Checkpoints live under `/data/checkpoints/<query>` on the `spark-checkpoints` volume. Keeping them in Garage would need `hadoop-aws` plus the AWS SDK v2 bundle in the image (about 600 MB). S3 also has no atomic rename, which the checkpoint file manager relies on. The cost: the checkpoint does not move with the job to another host. In Kubernetes (Phase 8) this becomes a PVC.

### Exactly-once into bronze, MERGE into silver
- Bronze uses Iceberg's streaming sink. The checkpoint records the Kafka offsets of each epoch, and Iceberg stores the query id and epoch in the snapshot summary. After a crash, a batch that was already committed is skipped, not appended again.
- Silver uses `foreachBatch`. It first runs `dropDuplicates` on the business key within the batch, then `MERGE INTO … ON key AND t.<time> BETWEEN lo AND hi WHEN NOT MATCHED THEN INSERT *`.
  - With only an INSERT clause, the MERGE writes only new files and rewrites no existing ones.
  - The time bound comes from the batch's min/max event time. It lets Iceberg prune files by column statistics, so the MERGE does not scan the whole table.
  - Trades use the bound as is: a trade id belongs to one `trade_time`. Quotes widen it by `QUOTE_DEDUP_WINDOW_S` (300 s), because a repeated `update_id` arrives with a later `ingest_ts`.
- Rows that fail data-quality rules go to `silver.*_rejected` with a reason, through the same kind of MERGE keyed on the bronze Kafka key, so a replay does not reject them twice. Rows that did not decode go to `md.dlq.v1` with `stage = "spark"` and base64 bytes.

### A finding about `from_avro`
In `PERMISSIVE` mode Spark's `from_avro` does not return NULL for a corrupt body. It returns a struct whose fields are all NULL (`AvroDataToCatalyst.nullResultRow`). So `decode_ok` also requires a field the schema declares non-nullable (`symbol`). The Spark test with a truncated frame caught this.

### Consequences
- Silver stays exactly-once without a stateful streaming `dropDuplicates`, so there is no state store to size or expire.
- The MERGE time bound assumes a duplicate arrives in the same batch window, or within 300 s for quotes. A trade replayed days later, for example from the Phase 5 backfill, is caught only if its `trade_time` falls inside the batch's range. For backfill this holds because a backfill batch covers that day's range.
- Measured live on 2026-12-19 after catching up a 2.2 M-trade backlog: 0 duplicate `(symbol, trade_id)` in `silver.trades` and 0 duplicate `(symbol, update_id)` in `silver.quotes`. Each bronze `(kafka_partition, kafka_offset)` appears exactly once. Evidence: `docs/evidence/`.
