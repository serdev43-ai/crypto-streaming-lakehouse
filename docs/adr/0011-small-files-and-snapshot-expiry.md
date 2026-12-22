# 0011 — Small files, snapshot expiry and damaged checkpoints

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
A micro-batch every 10 s commits small files. After about three days bronze held about 50 000 files per table, 8–15 KB each. The hourly `expire_snapshots` procedure compares complete file lists as Spark jobs. It ran out of the driver's 1400m heap and took two streaming queries down with it.

## Decision outcome
- **Expiry through Iceberg's Java API** (`table.expireSnapshots()`), which reads only the manifests of the snapshots it removes.
- **Expiry keeps the snapshots the streaming queries resume from**, read from their checkpoints. A query whose snapshot is gone cannot start again.
- **Bronze writes one file per commit** (`coalesce(1)`).
- **`make maintain`**: compaction, manifest rewrite, expiry. Bronze is bin-packed, silver keeps its sort order, gold only for finished days because the stream rewrites today's files. Scheduled hourly.
- **Snapshots are kept for 1 h**, not the brief's 24 h: at about 4 900 snapshots per table the catalog database was OOM-killed.
- **Orphan files are listed only.** Deleting them needs `--delete-orphans`.

First run (`docs/evidence/maintenance_2026-12-22.txt`), 9 min 15 s with the stream stopped:

| Table | Files before | After |
|---|---|---|
| bronze.trades_raw | 49 788 | 5 |
| bronze.quotes_raw | 50 159 | 8 |
| silver.trades | 9 915 | 4 |
| silver.quotes | 9 883 | 5 |

The manifest rewrite can lose a race with a streaming commit. Iceberg rejects it and nothing is written, so the call is repeated (`docs/evidence/phase5_hourly_2026-12-22.txt`).

Compaction commits `replace` snapshots, which the streaming reader skips, so nothing is read twice (`tests/spark/test_maintenance.py`).

## Damaged checkpoints
Spark renames offset and commit files into place without fsync. When the VM's disk fails, the newest ones can come back with 0 bytes and Spark refuses to start. It happened on 2026-12-19 and twice on 2026-12-22. The driver now repairs this before the queries start:

- Silver and gold sinks are idempotent MERGEs. The empty files are set aside and the batch is planned again.
- The bronze sink appends. The driver asks the table whether it holds rows past the previous batch's Kafka offsets. If so, the batch was written, and its end offsets are read back from the table. If not, it is planned again.

Files are renamed to `.torn-<batch>`, never deleted. Anything else stops the driver with an error.

## Consequences
- Time travel on live tables reaches back one hour only; the demos use their own copy.
- Compaction needs free disk for a second copy of the data until the old snapshots expire.
