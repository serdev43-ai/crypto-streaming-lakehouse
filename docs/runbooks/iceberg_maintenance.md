# Iceberg maintenance

Runs hourly at :10 (`make maintain`): compaction, manifest rewrite, snapshot expiry. This page is for when it fails or when tables grow.

## Symptoms
- `BatchJobFailed` for `hourly/maintenance`, or batches that get slower over days.
- Pipeline Health: "Iceberg tables" (files and snapshots per table), "Scheduled steps, last run".

## Diagnosis
Number and size of files:
```bash
make sql q="SELECT count(*) AS files, round(avg(file_size_in_bytes) / 1048576, 2) AS avg_mb, sum(record_count) AS rows FROM silver.trades.files"
```

Many files under 1 MB mean that compaction does not run.

## Fix
| Task | Command |
|---|---|
| Compact and expire now | `make maintain` |
| Remove days beyond the retention | `make lakehouse-trim` |
| List files that no snapshot uses | `make maintain ARGS="--orphans"` |

Do not start any of them while the stream catches up, or when a scheduled job is due.

- **Do not call the `expire_snapshots` procedure by hand.** It compares full file lists and ran the driver out of memory; it also does not know which snapshots the streaming queries still need (ADR 0011).
- Deleting orphans needs `--delete-orphans`. Look at the list first: a file of a running commit is also "orphaned". Only files older than three days are listed.
- `CommitFailedException` once: a race with the stream. Nothing was written, the step is repeated.
- Compaction needs free disk for a second copy of the data: [host_resources](host_resources.md).

## A bad write
Live tables keep one hour of snapshots, so act at once. `make demo-time-travel` shows this on a copy:
```sql
SELECT snapshot_id, committed_at, operation FROM gold.ohlcv_1m.snapshots ORDER BY committed_at DESC LIMIT 5;
CALL lake.system.rollback_to_snapshot('gold.ohlcv_1m', <snapshot_id>);
```

Stop the stream first and prefer `make reaggregate` for gold: it rebuilds the windows from silver without a rollback.

## Verification
Files per table went down and the data is the same:
```bash
make verify-gold
```
