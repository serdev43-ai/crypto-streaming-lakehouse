# 0012 — Cron in a container instead of an orchestrator; no Trino

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
Maintenance, data-quality checks, late-data fix-up, backfill and reconciliation have to run on a schedule. The Docker VM has 7.65 GiB, and the streaming driver needs about 2 GiB of it.

## Considered options
1. Dagster or Prefect.
2. `supercronic` in a container built from the Spark image.
3. Cron on the host.

## Decision outcome
Option 2: the `batch` service, profile `orchestration`, schedule in `orchestration/crontab`.

- A Dagster daemon and webserver of another project on this machine use 0.6–0.8 GiB while idle. There are three jobs, and none passes data to another, so a scheduler with a UI and a database is not worth that.
- `supercronic` is one static binary (sha256 pinned). It logs to stdout and passes the container's environment to the jobs.
- `run_job.sh` takes a lock, so only one Spark JVM runs next to the stream. Memory is used only while a job runs.

| When (UTC) | Job |
|---|---|
| every 15 min | data-quality checks |
| hourly | maintenance, then gold again from silver for the last two hours |
| 05:00 | gap backfill for yesterday, reconciliation, trim |

The brief asks for checks every 5 minutes. Each run starts a JVM, so every 15 minutes is the compromise.

**No Trino.** It is optional in the brief, and its image alone is 1.1 GB compressed. Time travel, rollback and partition evolution are shown with Spark SQL on a throw-away copy.

## Consequences
- No retries, history or backfill UI. Failed steps show up in the container log and the exit code; check results are kept in `gold.dq_results`.
- Gold has two writers now. A MERGE that loses an Iceberg commit conflict wrote nothing and is run again (`gold.merge_with_retry`).
- With more jobs or dependencies between them, an orchestrator would be the right choice.
