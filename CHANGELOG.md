# Changelog

All notable changes, grouped by phase. Format follows [Keep a Changelog](https://keepachangelog.com/); commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## [Unreleased]

- Fixed: CI referred to a tag of `astral-sh/setup-uv` that does not exist (found by the first run on GitHub).

## [1.0.0] - 2026-12-24

### Phase 9 — final documentation (2026-12-23 to 24)
- New documents: data model, cost estimate for AWS, what changes at 100 times the load, interview notes, indexes of decisions and evidence. The README was rewritten around guarantees, failures and limitations.
- CI: the producer against a real broker and registry, and a check of the links in the documentation (`make check-links`).
- Removed: the topic `md.trades.backfill.v1`. Nothing ever wrote to it; dumps go into bronze directly (ADR 0010).
- `make record-demo`: the screenshots and the GIF of the README, recorded from the running dashboards.
- The Quickstart was run from a fresh clone with empty volumes and no build cache.
- Fixed: `make verify-serving` on a stack that has just started failed without saying that there was nothing to compare yet (found by the fresh clone).
- Fixed: the check for missing trade ids raised a false alert during the first hour of a new installation (also found by the fresh clone).
- Fixed: `host-metrics` ignored SIGTERM, so every stop took the full timeout.
- Phase 8 (Kubernetes) was optional and is left out: the laptop has no memory for it.

### Phase 7 — failure drills, runbooks, AWS mirror (2026-12-23)
- Six failure drills (`make drills`). Each writes a transcript with the alert times and proves by SQL that nothing was lost or doubled (`make drill-proof`).
- `make dlq-redrive`: sends records from the dead-letter topic back; a dry run by default, never twice.
- The producer writes with its own schema version and refuses to start when that is not registered. CI compares the schemas with the previous revision (`make schemas-compat`).
- Runbooks for every alert (`docs/runbooks/`); unit tests check the links and the `make` targets in them.
- Terraform module for AWS: S3, 14 Glue Iceberg tables generated from the same SQL, MSK Serverless, EMR Serverless, Athena, IAM. Never applied to real AWS. Checked by a plan without credentials, 7 tests with a mocked provider, and apply and destroy of 73 resources on AWS Emulator (ADR 0014).
- Fixed: a driver killed between its two gold writes left candles open in ClickHouse for ever (31 on this day). ClickHouse is written first now, Iceberg last (ADR 0009). `make verify-serving` compares all four gold tables, not one.
- Fixed: `make test-spark` collected unit tests that need files outside the Spark image; it now runs `tests/spark` only.
- Fixed: Glue column types had to be JSON (found by `terraform test`); buckets are never empty because Glue writes table metadata into them (found by the emulator).
- Incident: another project's tests used up the memory of the Docker VM and the driver was restarted several times; nothing lost in the ranges checked (`docs/evidence/incident_vm_memory_2026-12-23.md`).
- Known gaps: the CI workflows have not run on GitHub yet; tflint's AWS rules run only there; a real `terraform apply` needs an AWS account.

### Phase 6 — observability (2026-12-22)
- Prometheus 3.13.7 LTS with nine targets, 14 alerts and unit tests for them (`make test-alerts`, also in CI). Alerts are shown, not sent (ADR 0013).
- Grafana 13.4.1 on port 3001: Market Live (ClickHouse) and Pipeline Health (Prometheus), provisioned from the repo. `make verify-dashboards` runs the query of every panel.
- New metrics: Kafka position of the Spark queries (so lag grows while a query hangs), gold watermark, result of each scheduled step, Iceberg file counts, free space on the laptop's disk. Catalog in `docs/metrics.md`; a unit test fails when a used metric is not described.
- `make demo`: starts the stack and counts two minutes of live traffic in every layer.
- Drill: `ProducerDisconnected` fired 73 s after the producer was stopped and cleared 18 s after its restart.
- Fixed: the two gold queries shared one ClickHouse session, so overlapping inserts stopped the streaming driver.
- Changed: finer latency buckets around 100 ms; the dashboard showed p50 175 ms where 109 ms had been measured.
- Known gaps: no external notifications; Iceberg table metrics appear only after a maintenance run; Spark tests next to the running stack nearly exhaust the VM's memory.

### Phase 5 — replay, backfill, maintenance, data quality (2026-12-22)
- `make replay`: re-reads trades from Kafka through the streaming code. Two runs over the same ten minutes left checksums of silver and gold unchanged.
- `make backfill`, `make backfill-gaps`: Binance daily dumps → bronze → silver → gold, sha256-checked, with a manifest that makes a second run skip (ADR 0010).
- `make reconcile`: gold 1m candles against the official klines, exactly. 2026-12-21: 7 346 of 21 600 minutes equal before the backfill, 21 600 of 21 600 after.
- `make dq`: ten checks, results in `gold.dq_results` and the Pushgateway.
- `make maintain`: compaction, manifest rewrite, snapshot expiry, orphan listing. Bronze went from about 50 000 files per table to 5 and 8 (ADR 0011).
- `batch` container with supercronic: checks every 15 minutes, maintenance and gold fix-up hourly, backfill and reconciliation at 05:00 UTC (ADR 0012).
- `make demo-time-travel`, `make demo-partition-evolution` on a throw-away copy.
- Fixed: the hourly snapshot expiry ran out of memory and stopped the streaming queries.
- Fixed: a disk failure could leave empty checkpoint files and the driver would not start. It now repairs them, and restores a bronze batch's offsets from the table.
- Fixed: ClickHouse merged parts are fsynced; `DROP TABLE … PURGE` works with the REST catalog.
- Fixed: hourly maintenance failed when the stream committed during the manifest rewrite; the call is now repeated.
- Spark image: dependencies and code are in separate layers, so a rebuild adds about 0.5 MB instead of 1.3 GB.
- Incident: the host disk filled up three times on 2026-12-22 and Docker's disk went read-only (`docs/evidence/incident_docker_disk_2026-12-22.txt`).
- Known gaps: quotes lost during an outage cannot be backfilled; dump trades do not reach ClickHouse `md.trades`; no Trino.

### Phase 4 — gold and serving (2026-12-22)
- Gold tables `ohlcv_1m`, `ohlcv_5m`, `spread_1m`, `anomalies_1m`: each micro-batch recomputes the windows it touched from silver and MERGEs them; no state store (ADR 0008). Final windows, late revisions counted in `gold_final_window_revisions_total`.
- `make reaggregate`: the same functions for a time range.
- ClickHouse 26.8 LTS: Kafka engine for trades and quotes, idempotent gold copies from Spark, live candle view (ADR 0009).
- `make verify-gold`, `make verify-serving`, `make e2e-latency`; integration tests for the serving layer.
- Measured: exchange → ClickHouse p50 1.09 s / p95 2.06 s, exchange → silver p50 15.7 s / p95 20.3 s. Trades per minute agree on both paths: 7 390 of 7 390 symbol-minutes, 2.87 M trades. RAM ≈ 3.1 GiB of 6.6 GiB limits.
- Known gaps: anomaly rows are not rescored when a candle is revised, and the spread rule is noisy in the first hour of history.
- Fixed, found by comparing the two paths on live data:
  - gold read stale silver metadata (per-session Iceberg cache) and lost trades;
  - windows that no later batch touched never became final;
  - a power loss lost rows whose offsets were already committed: fsync is now on in the Redpanda topics and ClickHouse tables, and `make ch-replay` re-reads a range.
- Fixed, memory: catalog Postgres was OOM-killed at ~4 900 snapshots per table, so the driver expires snapshots hourly. The Spark container hit its own limit, so gold no longer starts Python workers and the heap is 1400m.

### Phase 3 — lakehouse bronze/silver (2026-12-19)
- Garage v2.6.0 (S3) and Lakekeeper v0.15.3 on Postgres (Iceberg REST catalog, remote signing). `catalog-init` creates the warehouse idempotently. MinIO's Docker Hub repo is gone, so Garage is used instead (ADR 0006).
- Spark image: Python 3.12 + JRE 21 + PySpark 4.1.4 from `uv.lock` and seven sha256-pinned connector jars (Iceberg 1.12.0). The official Spark image ships Python 3.10 (ADR 0002).
- Iceberg DDL for `bronze`, `silver` and `gold` namespaces; `make iceberg-init`, `make sql`.
- Streaming: Kafka → bronze decodes Confluent-framed Avro in Spark and keeps undecodable records with their raw bytes. Bronze → silver applies DQ rules, sends rejects to `*_rejected` and undecodable rows to the DLQ, and dedups with an insert-only MERGE that has a time bound (ADR 0007).
- Prometheus exporter for streaming queries (`StreamingQueryListener`) on :8001.
- Spark tests in the Spark image (`make test-spark`, CI job `spark`): decode, corrupt frames, MERGE idempotency, enrichment, DQ, DLQ, quotes.
- Fixed while testing: jars were unreadable for the non-root user (`ADD` writes 0600). `from_avro` PERMISSIVE returns an all-NULL struct, not NULL, for a corrupt body. Decimal division lost the scale of `spread_bps`.
- Live run: 2.2 M trades and 3.6 M quotes backlog caught up, 0 duplicates in silver, one row per Kafka offset in bronze (`docs/evidence/spark_live_2026-12-19.txt`).
- `make lakehouse-trim`: drops day partitions older than `LAKEHOUSE_RETENTION_DAYS` and expires snapshots older than 1 h. Measured growth before it: about 1.9 GB/day and 170 k objects/day on quiet weekend traffic, mostly commit metadata. One run took the bucket from 1.4 GB / 58.7 k objects to 0.84 GB / 42.1 k.
- Incident: the host disk filled up, the Docker VM lost writes, Garage's sqlite metadata and the last Spark checkpoint entry were corrupted. Recovery was a rebuild from Kafka. Garage now runs with `metadata_fsync` / `data_fsync` (`docs/evidence/incident_disk_full_2026-12-19.txt`).
- Lakekeeper memory limit 256 → 512 MiB after an OOM kill on tables with ~2 800 snapshots. `schemas-init` and `catalog-init` no longer build the producer image a second time, which failed with "image already exists".
- Measured RAM: the stack uses ≈ 2.5 GiB (Spark 2.0 GiB) against 5.4 GiB of limits.
- Spark test image 3.24 → 2.01 GB: no recursive `chown` of the venv (it copied the whole venv into a new layer).

### Phase 2 — ingestion (2026-12-18)
- Avro schemas `TradeV1`, `QuoteV1`, `DlqEnvelopeV1` (decimal(28,8) prices) and `make schemas-register` / `schemas-check` (BACKWARD, TopicNameStrategy).
- Async producer: combined-stream sessions with read timeout, full-jitter backoff, make-before-break rotation (24 h limit and `serverShutdown` notice), trade-id dedup and gap detection with a JSONL gap log, DLQ, idempotent Avro Kafka sink keyed by symbol, `/metrics` + `/healthz`, replay mode.
- Unit tests with a local fake Binance server (drop, silent link, rotation, shutdown notice, unreachable host) and an Avro round-trip; coverage 88 %.
- Live smoke run against Binance: 30 streams, one forced rotation, 0 duplicate trades.
- Compose `lite` profile: Redpanda v26.3.2 (Kafka API + Schema Registry), Console on :8090, idempotent topic init (`rpk`), schema registration as a one-shot ops container, producer image (multi-stage uv build, non-root, healthcheck).
- `make peek-trades`, `make schemas-register`, `make schemas-check`; integration tests against the running broker.
- Network-loss drill with evidence: read timeout → backoff → reconnect, one gap per symbol logged, 0 Kafka send errors.
- Measured RAM (326 MiB for the stack) and on-disk record sizes (38.8 B/quote, 100.6 B/trade); partition skew documented.
- Fixed: module-level loggers ignored `configure_logging()` and printed console output in containers instead of JSON.
- ADRs 0003 (decimals), 0004 (reconnect and delivery), 0005 (Redpanda, topic layout, retention).

### Phase 1 — scaffolding (2026-12-18)
- Python 3.12 project with uv, ruff, mypy (strict), pytest, pre-commit (incl. conventional commit check).
- Self-documenting Makefile; GitHub Actions CI (lint, types, unit tests with coverage summary, pre-commit).
- Typed settings (`csl.common.config`) and JSON logging (`csl.common.logging`).
- Real Binance fixtures: 90 s WebSocket recording (trade + bookTicker) and one full daily trades dump + 1m klines with checksums.
- Typed parsers for WS frames (`csl.producer.messages`) and dump CSVs (`csl.batch.dump_csv`) with tests.
- Docs: project brief, data source notes, ADR 0001 (ADRs) and 0002 (versions).
