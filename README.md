# crypto-streaming-lakehouse

[![CI](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A real-time market-data lakehouse: live Binance spot trades and best bid/ask quotes for 15 USDT pairs flow through Redpanda (Kafka API) with Avro schemas into Apache Iceberg (bronze → silver → gold) via Spark Structured Streaming, and into ClickHouse for sub-second Grafana dashboards. Built so that a crash, a reconnect or a replay never loses or duplicates a trade. Runs on a laptop in Docker for $0.

> **Status: work in progress.** Numbers in this README come only from real runs (raw output in [`docs/evidence/`](docs/evidence/)); anything not measured yet says `TODO: measure`.

## Progress

| Phase | Scope | Status |
|---|---|---|
| 1 | Scaffolding, tooling, CI, real recorded Binance sample | done |
| 2 | Redpanda + Schema Registry, resilient async producer | done |
| 3 | Object store + Iceberg REST catalog, Spark bronze/silver | done |
| 4 | Gold OHLCV/spread/anomalies, ClickHouse serving layer | done |
| 5 | Replay, historical backfill, maintenance, DQ, scheduling | done |
| 6 | Prometheus + Grafana dashboards, alerts | done |
| 7 | Failure drills, runbooks, Terraform AWS path | done |
| 8 | (optional) kind + Helm | next |
| 9 | Final docs, demo GIF, v1.0.0 | — |

## Who uses this and what it answers

A small quant/research desk and its ops engineer:

1. 1m / 5m OHLCV, VWAP and trade count per symbol — live and historical.
2. Bid/ask spread (absolute and in bps), its 1m average/max, and when it blows out.
3. Which symbols show anomalies now: price z-score, volume spike, spread blow-out.
4. Taker-buy vs taker-sell share of volume per minute.
5. Is the pipeline healthy: events/sec, reconnects, consumer lag, watermark delay, late and dead-lettered events, end-to-end latency.
6. Do streamed candles reconcile with Binance's official historical klines?

## Architecture (target)

```mermaid
flowchart LR
  WS["Binance WS<br/>trade + bookTicker"] --> P["async producer<br/>reconnect · gap detection · DLQ"]
  P -->|Avro, key=symbol| RP[("Redpanda<br/>+ Schema Registry")]
  RP --> SP["Spark Structured Streaming"]
  RP -->|Kafka engine| CH[("ClickHouse")]
  SP --> B["bronze<br/>raw records"] --> S["silver<br/>deduped trades/quotes"] --> G["gold<br/>OHLCV · spread · anomalies"]
  subgraph Iceberg on S3-compatible storage
    B
    S
    G
  end
  G -->|idempotent upsert| CH
  CH --> GF["Grafana"]
  PR["Prometheus"] --> GF
  BATCH["batch: replay · backfill · maintenance · DQ · reconcile"] --> S
  BATCH --> G
```

## Quickstart

Prerequisites: Docker (arm64 or x86_64), `make`, [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env
make install      # uv sync + pre-commit hooks
make lint test    # ruff, mypy, unit tests
```

Start the ingestion stack and look at the data:

```bash
make up            # Redpanda + Schema Registry + Console + producer (lite profile)
make peek-trades   # decode the next 5 Avro trades from md.trades.v1
curl -s localhost:8000/metrics | grep producer_messages_sent_total
make test-int      # producer → Redpanda → consume back, schema compatibility
make down
```

The same `make up` starts the lakehouse (Phase 3): Garage (S3), Lakekeeper (Iceberg REST catalog), ClickHouse, and one Spark driver with six streaming queries (Kafka → bronze → silver → gold, for trades and quotes).

```bash
make test-spark    # Spark tests in the Spark image (no Java on the host)
make sql q="SELECT count(*) FROM silver.trades"
make sql q="SELECT symbol, trade_id, count(*) c FROM silver.trades GROUP BY 1,2 HAVING c > 1"   # 0 rows
make lakehouse-trim   # keep LAKEHOUSE_RETENTION_DAYS days, expire snapshots (run daily; ~2 GB/day otherwise)
curl -s localhost:8001/metrics | grep spark_query_input_rows_per_second
```

Gold and the serving layer (Phase 4). ClickHouse reads Kafka itself, and Spark writes it the finished candles, so the two paths check each other:

```bash
make verify-gold      # unique keys, all symbols, candles = an independent recount from silver
make verify-serving   # four gold tables in ClickHouse = Iceberg; trades per minute agree on both paths
make e2e-latency      # p50/p95/p99 per path, saved to docs/evidence/
make ch q="SELECT * FROM md.ohlcv_1m_live WHERE symbol = 'BTCUSDT' ORDER BY window_start DESC LIMIT 5"
make reaggregate FROM=2026-12-21T06:00 TO=2026-12-21T08:00   # rebuild gold for a range from silver
make ch-replay SINCE=2026-12-21T15:50                        # re-read trades from Kafka into ClickHouse
```

The batch side (Phase 5) runs in one-off containers, or on a schedule with `make up-batch` ([crontab](orchestration/crontab)):

```bash
make replay FROM=2026-12-22T09:05 TO=2026-12-22T09:15   # Kafka → silver → gold again; prints checksums before and after
make backfill SYMBOLS=btcusdt,ethusdt START=2026-12-21 END=2026-12-21   # Binance daily dumps, sha256-checked
make backfill-gaps DATE=2026-12-21   # the same for every symbol with missing trade ids
make reconcile DATE=2026-12-21       # gold candles vs the official ones, exact
make dq                              # ten data-quality checks, exit 1 on FAIL
make maintain                        # compact small files, expire snapshots
make demo-time-travel demo-partition-evolution   # Iceberg demos on a throw-away copy
```

> **Disk.** The Spark image is 1.85 GB and the test image 2.05 GB; a code change adds about 0.5 MB. Docker Desktop's disk file grows with use and only slowly gives space back. When the host disk fills up, Docker's VM stops with `I/O error` and its disk turns read-only until Docker Desktop is restarted. This happened several times on this laptop ([19 Dec](docs/evidence/incident_disk_full_2026-12-19.txt), [22 Dec](docs/evidence/incident_docker_disk_2026-12-22.txt)). Keep at least 15 GB free.

## Does it agree with Binance?

Gold 1-minute candles for 2026-12-21 against Binance's official klines: open, high, low, close, volume and trade count, compared exactly (`make reconcile`). The laptop was asleep or off for most of that day.

| | Minutes equal | Trades |
|---|---|---|
| Live stream only ([report](docs/evidence/reconciliation_2026-12-21_before.md)) | 7 346 of 21 600 | 2 819 778 of 7 362 415 |
| After `make backfill-gaps` ([report](docs/evidence/reconciliation_2026-12-21.md)) | **21 600 of 21 600** | **7 362 415 of 7 362 415** |

Before the backfill every differing minute was explained by missing trade ids; no minute with complete data differed.

| URL | What |
|---|---|
| http://localhost:8090 | Redpanda Console (topics, schemas) — 8090 because 8080 is usually taken by Airflow/Spark |
| http://localhost:8000/metrics, /healthz | producer metrics and health |
| localhost:19092 / http://localhost:8081 | Kafka API / Schema Registry |
| http://localhost:8181/catalog, /management | Lakekeeper Iceberg REST catalog |
| http://localhost:3900 | Garage S3 API (dev key in `.env.example`) |
| http://localhost:4040, http://localhost:8001/metrics | Spark UI, streaming query metrics |
| http://localhost:8123 | ClickHouse HTTP (user and password in `.env.example`) |
| http://localhost:3001 | Grafana, no login (3001 because 3000 is often taken) |
| http://localhost:9090 | Prometheus: targets, alerts |
| http://localhost:9091 | Pushgateway: results of the last batch jobs |

Offline (Binance unreachable): set `PRODUCER_SOURCE=replay` in `.env` to feed the recorded capture through the same pipeline.

## Dashboards and alerts

`make demo` starts everything, prints the URLs and counts two minutes of live traffic in every layer.

**Market Live** (ClickHouse): candles with VWAP, taker volume, spread, movers, anomalies.

![Market Live dashboard](docs/images/market_live.png)

**Pipeline Health** (Prometheus): rates per stage, Kafka lag, latency, data-quality checks, batch jobs, Iceberg files, disk and memory. The dip at 19:38 is the drill below.

![Pipeline Health dashboard](docs/images/pipeline_health.png)

Fourteen alerts with unit tests (`make test-alerts`), shown on the dashboard and in Prometheus; nothing is sent. Drill on 2026-12-22: the producer was stopped, `ProducerDisconnected` fired after 73 s and cleared 18 s after the restart ([raw output](docs/evidence/phase6_observability_2026-12-22.txt)). Every metric is described in [docs/metrics.md](docs/metrics.md); the choices are in [ADR 0013](docs/adr/0013-observability.md).

Every alert links to a [runbook](docs/runbooks/README.md).

## Breaking it on purpose

`make drills` lists six failure drills. Each one breaks something, notes when alerts fire, and then checks the minutes around it with SQL: no hole or repeat in the Kafka offsets of bronze, every trade in silver once, gold and ClickHouse equal to silver.

| Drill (2026-12-23) | What happened | Trades checked | Lost / doubled |
|---|---|---|---|
| [Spark killed in the middle of a batch](docs/evidence/drill_kill_spark_2026-12-23.md), down 150 s | `StreamingQueryDown` after 65 s, resumed from the checkpoints | 45 444 | 0 / 0 |
| [Kafka broker restarted](docs/evidence/drill_broker_restart_2026-12-23.md) | healthy again within seconds, neither producer nor Spark stopped | 23 539 | 0 / 0 |
| [Object storage down for 60 s](docs/evidence/drill_store_down_2026-12-23.md) | the Spark driver stopped, Docker restarted it, no manual step | 33 411 | 0 / 0 |
| [Producer without network for 30 s](docs/evidence/drill_ws_chaos_2026-12-23.md) | reconnected by itself; 1 059 trades never arrived and need the daily dump, the quotes are lost | 25 685 | 0 / 0 of what arrived |
| [Undecodable messages in the live topic](docs/evidence/drill_poison_pill_2026-12-23.md) | set aside in the dead-letter topic, `DLQRateHigh` after 40 s, the stream kept running | 28 537 | 0 / 0 |
| [Schema changes](docs/evidence/drill_schema_break_2026-12-23.md) | three breaking ones rejected with 409, an optional field read together with old records | own topic | - |

The memory of the Docker VM ran out for real on the same day: [several unplanned restarts, nothing lost in the ranges checked](docs/evidence/incident_vm_memory_2026-12-23.md).

## AWS mirror

`infra/terraform` describes the same system in AWS: S3, Glue tables, MSK Serverless, EMR Serverless, Athena, IAM roles. **It was never applied to real AWS**, which needs an account with a payment card. What was checked, all without an account:

| Command | Result |
|---|---|
| `make tf-check` | 7 tests against a mocked provider pass |
| `make tf-plan` | 73 resources to add ([plan](docs/evidence/terraform_plan.txt)) |
| `make tf-emulator` | on AWS Emulator: 73 created, second plan empty, 73 destroyed ([log](docs/evidence/terraform_emulator_2026-12-23.txt)) |

[What replaces what](docs/aws_mapping.md) and what would change in the code; costs and choices in [ADR 0014](docs/adr/0014-aws-mirror.md).

## Measured latency

Five minutes of live traffic, 21 168 trades, 2026-12-22 ([raw output](docs/evidence/latency_2026-12-22.txt), `make e2e-latency`). Measured from the exchange's trade time.

| Path | p50 | p95 | p99 |
|---|---|---|---|
| exchange → producer | 109 ms | 113 ms | 121 ms |
| exchange → ClickHouse `md.trades` | 1.09 s | 2.06 s | 2.15 s |
| exchange → Iceberg `silver.trades` | 15.7 s | 20.3 s | 20.8 s |
| minute closes → final candle in ClickHouse | 60.2 s | 60.2 s | 60.2 s |

ClickHouse latency is set by its 2 s flush, silver by two 10 s triggers. A candle is final after 30 s of allowed lateness plus the 30 s gold trigger; `md.ohlcv_1m_live` shows it provisionally before that.

## RAM budget

The Docker VM on the development laptop has 7.65 GiB (measured with `docker info`), less than the 10–12 GB the plan assumed, so the `lite` profile is sized for it.

| Service | Profile | mem_limit | Measured (`docker stats`, live traffic) |
|---|---|---|---|
| redpanda | lite | 1536 MiB | 558.2 MiB |
| redpanda-console | lite | 256 MiB | 41.4 MiB |
| producer | lite | 256 MiB | 77.1 MiB |
| garage | lite | 128 MiB | 48.5 MiB (117.6 MiB right after writes) |
| catalog-db (Postgres) | lite | 512 MiB | 107.9 MiB (OOM-killed at 256 MiB with ~4 900 snapshots per table) |
| lakekeeper | lite | 512 MiB | 117.9 MiB (OOM-killed once at 256 MiB) |
| clickhouse | lite | 1024 MiB | 422.5 MiB |
| spark-streaming | lite | 2560 MiB | 1.85 GiB, up to 2.16 GiB (driver heap 1400m + JVM off-heap + Python) |
| prometheus | lite | 384 MiB | 81.6 MiB |
| grafana | lite | 384 MiB | 341.9 MiB with dashboards open (209 MiB of it is not file cache) |
| pushgateway | lite | 64 MiB | 23.5 MiB |
| host-metrics | lite | 64 MiB | 25.3 MiB |
| topics-init, schemas-init, catalog-init, lakekeeper-migrate | lite (one-shot) | 128 MiB each | exit after setup |
| **lite total** | | **7680 MiB** | **≈ 3.6 GiB** |
| batch | orchestration | 1792 MiB | 17.1 MiB idle, 1.3 GiB while a job runs |
| **with orchestration** | | **9472 MiB** | **≈ 3.7 GiB idle, 5.2 GiB during a job** |

With other projects' containers running (1.2–1.5 GiB), the VM has about 2.1 GiB available when idle and 0.55 GiB during a job. `make test-spark` next to the stream leaves less than 0.2 GiB and slows everything down: run it between scheduled jobs.

Phase 7 adds no services. The proof of a drill is a batch job; `make tf-emulator` runs a container limited to 1 GiB (724 MiB measured) and should not run next to a drill.

Raw output: [Phase 2](docs/evidence/docker_stats_phase2_2026-12-18.txt), [Phase 3](docs/evidence/docker_stats_phase3_2026-12-20.txt), [Phase 4](docs/evidence/phase4_live_2026-12-22.txt), [Phase 5](docs/evidence/phase5_batch_2026-12-22.txt), [Phase 6](docs/evidence/phase6_observability_2026-12-22.txt) (the values above, 19:56:47 UTC). The limits add up to more than the VM has; jobs run one at a time, so the measured sum is what counts. `make sql`, `make lakehouse-trim`, `make reaggregate` and `make verify-*` each start a second Spark driver (768m heap, about 1 GiB resident) next to the streaming one.

The Docker VM is shared with other projects' containers, which have no memory limits. On 2026-12-19 a global OOM in the VM killed the Spark JVM during the backlog catch-up while a `make sql` driver was running. The container restarted and resumed from its checkpoints with no duplicates. The same happened on 2026-12-21 with ClickHouse added. The stack fits in this VM only while other projects' heavy containers are stopped.

## Repo map

| Path | What |
|---|---|
| `src/csl/` | Python package: `common`, `producer`, `streaming`, `batch`, `quality`, `serving` |
| `sql/` | Iceberg DDL and ClickHouse DDL |
| `orchestration/` | batch schedule (supercronic) and its job runner |
| `scripts/` | tools: `record_ws_sample.py`, `ch_replay.sh`, `drills.py`, `glue_tables.py`, `tf_emulator.sh` |
| `tests/` | `unit`, `integration`, `fixtures` (real recorded Binance data) |
| `infra/terraform/` | AWS mirror: module, plan-only and emulator environments (never applied to real AWS) |
| `docs/` | [project brief](docs/PROJECT_BRIEF.md), [data sources](docs/data_sources.md), [ADRs](docs/adr/), [runbooks](docs/runbooks/README.md), [AWS mapping](docs/aws_mapping.md) |

## License

MIT — see [LICENSE](LICENSE).
