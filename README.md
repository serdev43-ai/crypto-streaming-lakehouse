# crypto-streaming-lakehouse

[![CI](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/ci.yml)
[![Terraform](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/terraform.yml/badge.svg)](https://github.com/serdev43-ai/crypto-streaming-lakehouse/actions/workflows/terraform.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Live Binance trades and quotes for 15 pairs, from WebSocket to Iceberg and ClickHouse, built so that a crash, a reconnect or a replay never loses or doubles a trade that reached Kafka.** Runs on a laptop in Docker for $0.

![Market Live and Pipeline Health dashboards](docs/images/demo.gif)

*Live data, recorded with `make record-demo`, five times faster than real time. The one alert is a real one: the laptop was short of disk space.*

- **Two paths that check each other.** Spark writes candles to Iceberg and ClickHouse; ClickHouse also reads Kafka itself. `make verify-serving` compares them.
- **Exact against the exchange.** After the daily backfill all 21 600 one-minute candles of a day equal Binance's official ones ([21 Dec](docs/evidence/reconciliation_2026-12-21.md), [22 Dec](docs/evidence/reconciliation_2026-12-22.md), [23 Dec](docs/evidence/reconciliation_2026-12-23.md)).
- **Broken on purpose, six ways.** Every drill ends with a proof in SQL ([below](#breaking-it-on-purpose)).

Every measured number here links to raw output in [`docs/evidence/`](docs/evidence/README.md).

## Who uses this and what it answers

A small quant or research desk and its ops engineer.

| Question | Where |
|---|---|
| 1. Candles (1 and 5 minutes), VWAP and trade count per symbol, live and historical | `gold.ohlcv_1m`, `gold.ohlcv_5m`; Market Live: *1-minute candles and VWAP* |
| 2. How wide is the spread, and when does it blow out? | `gold.spread_1m`; *Spread now*, *Spread, basis points* |
| 3. Which symbols behave oddly now? | `gold.anomalies_1m`; *Anomalies, all symbols*, *Movers, last 15 minutes* |
| 4. Who is pushing, buyers or sellers? | `gold.ohlcv_1m.taker_buy_volume`; *Volume by taker side* |
| 5. Is the pipeline healthy? | Prometheus; the Pipeline Health dashboard and 14 alerts |
| 6. Do our candles match the exchange's? | `gold.reconciliation_daily`; `make reconcile` |

## Architecture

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

The life of one trade, with the median delays measured on 2026-12-24 ([raw output](docs/evidence/latency_2026-12-24.txt)):

```mermaid
sequenceDiagram
  participant X as Binance
  participant P as producer
  participant K as Redpanda
  participant C as ClickHouse
  participant S as Spark
  participant I as Iceberg
  X->>P: trade 123 of BTCUSDT
  Note over P: is 123 the next id? if not, log the gap
  P->>K: Avro, key = symbol (0.2 s after the trade)
  K->>C: read by the Kafka engine (1.2 s)
  K->>S: next 10 s batch
  S->>I: bronze: the record as it came, with its offset
  S->>I: silver: MERGE on (symbol, trade_id) (16 s)
  S->>S: every 30 s: recompute the touched minutes from silver
  S->>C: candle, provisional or final
  S->>I: gold: MERGE on (symbol, minute)
```

## Quickstart

Needs Docker with about 8 GB of memory for its VM and 15 GB of free disk, `make`, and [uv](https://docs.astral.sh/uv/). arm64 and x86_64.

```bash
cp .env.example .env
make install
make demo          # builds, starts everything, prints the URLs, counts two minutes of traffic per layer
```

On a fresh clone everything was healthy after 93 seconds, with the base images already downloaded ([output](docs/evidence/fresh_clone_2026-12-24.txt)).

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

`make down` stops it and keeps the data, `make nuke` deletes the volumes too (asks first). If Binance is unreachable, set `PRODUCER_SOURCE=replay` in `.env`: the producer then sends a short recorded sample.

`make help` lists every target. The useful ones:

```bash
make sql q="SELECT count(*) FROM silver.trades"            # Spark SQL on Iceberg
make ch q="SELECT * FROM md.ohlcv_1m_live LIMIT 5"         # ClickHouse
make verify-gold verify-serving                            # are the layers equal? (12 minutes after the start)
make replay FROM=2026-12-22T09:05 TO=2026-12-22T09:15      # Kafka again, checksums before and after
make backfill SYMBOLS=btcusdt START=2026-12-21 END=2026-12-21   # Binance daily files
make reconcile DATE=2026-12-21                             # against the official candles
make reaggregate FROM=2026-12-21T06:00 TO=2026-12-21T08:00 # gold again from silver
make up-batch                                              # the scheduled jobs (orchestration/crontab)
make demo-time-travel demo-partition-evolution             # Iceberg demos on a throw-away copy
```

## Data model

| Layer | One row is | Unique by |
|---|---|---|
| bronze | a Kafka record with its original bytes | topic, partition, offset |
| silver | a trade or a quote | `symbol, trade_id` / `symbol, update_id` |
| gold | a minute (or five) of one symbol | `symbol, window_start` |

Tables, columns, partitions and the ClickHouse side: [docs/data_model.md](docs/data_model.md).

## Guarantees, hop by hop

| Hop | Guarantee | How |
|---|---|---|
| Binance → producer | **At most once.** What is sent while we are away is gone | Trade ids have no holes, so every gap is found. The next daily file fills the trades; missing quotes stay missing |
| producer → Redpanda | No duplicates from retries, order kept per symbol | Idempotent producer, `acks=all`, key = symbol |
| Redpanda → bronze | Each offset once | Offsets in the Spark checkpoint, one atomic Iceberg commit per batch |
| bronze → silver → gold | A repeated batch changes nothing | MERGE on natural keys; gold is recomputed, not added up |
| Redpanda → ClickHouse trades | At least once, duplicates removed on read | ReplacingMergeTree on `(symbol, trade_id)`, queries use `FINAL` |
| Redpanda → ClickHouse quotes | At least once, **duplicates possible** | Dashboards only; the exact copy is `silver.quotes` |
| gold → ClickHouse | At least once, the newest version wins | Written before the Iceberg commit, so a crash in between repeats it ([ADR 0009](docs/adr/0009-serving-layer-idempotency.md)) |

**Late data.** Nothing is dropped for being late. A minute becomes final 30 s after its end, in event time. A later trade still goes to silver, its minute is computed again, and `gold_final_window_revisions_total` counts the change. An hourly job recomputes the last two hours as a safety net. There is no Spark watermark, because no query keeps state ([ADR 0008](docs/adr/0008-gold-output-mode.md)).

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

**One day the laptop slept.** On 2026-12-21 it was off or asleep for most of the day, and the stream alone had 7 346 of 21 600 minutes right. Trade ids showed the holes, `make backfill-gaps` loaded Binance's daily files through the same silver code, and afterwards all 21 600 minutes and 7 362 415 trades were equal ([before](docs/evidence/reconciliation_2026-12-21_before.md), [after](docs/evidence/reconciliation_2026-12-21.md)). Every minute that differed before was explained by missing ids.

**What was not planned taught more.** The disk filled up and left empty checkpoint files ([incident](docs/evidence/incident_docker_disk_2026-12-22.txt)); the driver now repairs them itself. The memory ran out and killed Spark between its two gold writes ([incident](docs/evidence/incident_vm_memory_2026-12-23.md)): no trade was lost, but 31 candles stayed open in ClickHouse, and a check that looked at one table of four had not seen it. The write order and the check were changed.

Every alert links to a [runbook](docs/runbooks/README.md).

## Dashboards

**Market Live** reads ClickHouse, **Pipeline Health** reads Prometheus. Fourteen alerts with unit tests (`make test-alerts`); they are shown, not sent. Metrics: [docs/metrics.md](docs/metrics.md), choices: [ADR 0013](docs/adr/0013-observability.md).

![Market Live dashboard](docs/images/market_live.png)

![Pipeline Health dashboard](docs/images/pipeline_health.png)

## Measured

Five minutes of live traffic, 24 171 trades, from the exchange's trade time (`make e2e-latency`, [2026-12-24](docs/evidence/latency_2026-12-24.txt)).

| Path | p50 | p95 | p99 |
|---|---|---|---|
| exchange → producer | 156 ms | 165 ms | 177 ms |
| exchange → ClickHouse `md.trades` | 1.20 s | 2.14 s | 2.92 s |
| exchange → Iceberg `silver.trades` | 16.1 s | 20.5 s | 28.9 s |
| minute closes → final candle in ClickHouse | 60.1 s | 60.6 s | 60.6 s |

ClickHouse latency is set by its 2 s flush, silver by two 10 s triggers. A candle is final after 30 s of allowed lateness plus the 30 s gold trigger; `md.ohlcv_1m_live` shows it before that.

**Small files.** The first compaction turned 49 788 files of `bronze.trades_raw` into 5 and 50 159 of `bronze.quotes_raw` into 8 ([output](docs/evidence/maintenance_2026-12-22.txt)). It runs hourly now.

### Memory

The development laptop's Docker VM has 7.65 GiB. Measured with live traffic ([2026-12-24](docs/evidence/docker_stats_v1_2026-12-24.txt)).

| Service | Profile | mem_limit | Measured (`docker stats`, live traffic) |
|---|---|---|---|
| redpanda | lite | 1536 MiB | 592.9 MiB |
| redpanda-console | lite | 256 MiB | 43.7 MiB |
| producer | lite | 256 MiB | 56.4 MiB |
| garage | lite | 128 MiB | 38.8 MiB (117.6 MiB right after writes) |
| catalog-db (Postgres) | lite | 512 MiB | 107.9 MiB (OOM-killed at 256 MiB with ~4 900 snapshots per table) |
| lakekeeper | lite | 512 MiB | 96.5 MiB (OOM-killed once at 256 MiB) |
| clickhouse | lite | 1024 MiB | 318.1 MiB |
| spark-streaming | lite | 2560 MiB | 2.29 GiB (driver heap 1400m + JVM off-heap + Python) |
| prometheus | lite | 384 MiB | 91.1 MiB |
| grafana | lite | 384 MiB | 274.2 MiB, 341.9 MiB with dashboards open |
| pushgateway | lite | 64 MiB | 26.1 MiB |
| host-metrics | lite | 64 MiB | 7.4 MiB |
| topics-init, schemas-init, catalog-init, lakekeeper-migrate | lite (one-shot) | 128 MiB each | exit after setup |
| **lite total** | | **7680 MiB** | **≈ 3.9 GiB** |
| batch | orchestration | 1792 MiB | 25.4 MiB idle, 1.3 GiB while a job runs |
| **with orchestration** | | **9472 MiB** | **≈ 3.9 GiB idle, 5.2 GiB during a job** |

The limits add up to more than the VM has; jobs run one at a time, so the measured sum is what counts. `make sql`, `make reaggregate` and `make verify-*` each start a second Spark JVM for about a minute (1 to 1.5 GiB). Containers of other projects in the same VM can take the memory Spark needs; Docker then restarts it and it resumes from its checkpoints.

Compose profiles: `lite` is everything above except `batch`, which is `orchestration` (`make up-batch`).

## Tests and data quality

| Command | What | In CI |
|---|---|---|
| `make lint test` | ruff, mypy strict, unit tests on recorded Binance messages | yes |
| `make test-spark` | the streaming code on a real local Iceberg catalog, crashes and replays included | yes |
| `make test-int` | the running stack from outside | the producer part; the rest needs live traffic |
| `make test-alerts` | alert rules with promtool | yes |
| `make schemas-compat` | Avro changes against the previous revision | yes |
| `make tf-check tf-plan` | Terraform with a mocked provider, plan without an account | yes |
| `make check-links` | links in these documents | yes, offline |

`make dq` runs ten checks every 15 minutes: freshness (market, slowest symbol), duplicates in three tables, missing trade ids, invalid trades and quotes, gold volume against silver, undecodable records. Results are kept in `gold.dq_results` and raise an alert.

## AWS mirror and cost

`infra/terraform` describes the same system with S3, Glue, MSK Serverless, EMR Serverless and Athena. **It was never applied to real AWS**, which needs an account with a payment card. Checked without one:

| Command | Result |
|---|---|
| `make tf-check` | 7 tests against a mocked provider pass |
| `make tf-plan` | 73 resources to add ([plan](docs/evidence/terraform_plan.txt)) |
| `make tf-emulator` | on AWS Emulator: 73 created, second plan empty, 73 destroyed ([log](docs/evidence/terraform_emulator_2026-12-23.txt)) |

**Estimated at about $1 050 a month**, 90 % of it for two always-on services; about $550 with small provisioned Kafka brokers. The math: [docs/cost.md](docs/cost.md). What replaces what: [docs/aws_mapping.md](docs/aws_mapping.md).

**At 100 times the load** the single producer process breaks first, then the partition that holds Bitcoin: [docs/scaling_100x.md](docs/scaling_100x.md).

## Choices and alternatives

| Chosen | Instead of | Because |
|---|---|---|
| Spark Structured Streaming | Flink | One engine for stream, backfill and maintenance, so replay runs the same code. Flink would give lower latency, which ClickHouse already covers |
| Recomputing windows | stateful aggregation | No state to size or lose, late trades just work ([ADR 0008](docs/adr/0008-gold-output-mode.md)) |
| Iceberg with a REST catalog | Delta Lake | Any engine can read and write through the catalog; partitions can change later ([ADR 0006](docs/adr/0006-object-store-and-catalog.md)) |
| Redpanda | Kafka | Broker and schema registry in one container, same API ([ADR 0005](docs/adr/0005-redpanda-vs-kafka.md)) |
| ClickHouse | Druid, Pinot | One process instead of a cluster of roles, reads Kafka itself ([ADR 0009](docs/adr/0009-serving-layer-idempotency.md)) |
| Garage | MinIO | MinIO's images are gone and its repository is archived ([ADR 0006](docs/adr/0006-object-store-and-catalog.md)) |
| cron in a container | Dagster | Three independent jobs do not need 0.6 GiB of scheduler ([ADR 0012](docs/adr/0012-batch-scheduler.md)) |

All decisions: [docs/adr](docs/adr/README.md).

## Limitations

- **Missing quotes cannot be recovered.** Binance publishes no history of them.
- **Everything is a single instance** on one laptop: one broker, one Spark driver, one ClickHouse. Restarts are survived, a lost disk is not.
- **Trades of today's gaps come tomorrow**, when the daily file appears (about 02:40 UTC).
- **Time travel on live tables reaches back one hour**: more snapshots exhausted the catalog's memory ([ADR 0011](docs/adr/0011-small-files-and-snapshot-expiry.md)).
- **Anomaly rules are simple** (z-score, volume, spread) and noisy while history is short. They are flags, not signals to trade on.
- **Alerts are not sent anywhere**, only shown.
- **Never run in AWS.** Prices and Terraform are checked as far as that is possible without an account.
- **CI has not run on GitHub yet**; its commands were run on the laptop.
- **The optional Kubernetes deployment was left out**: the laptop has no memory for it.

## Repo map

| Path | What |
|---|---|
| `src/csl/` | Python package: `common`, `producer`, `streaming`, `batch`, `quality`, `serving` |
| `schemas/avro/`, `sql/` | Avro schemas; Iceberg and ClickHouse tables |
| `compose/` | the local stack: images, configuration, dashboards, alert rules |
| `orchestration/` | batch schedule (supercronic) and its job runner |
| `infra/terraform/` | AWS mirror: module, plan-only and emulator environments |
| `scripts/` | drills, demo, recording, emulator run |
| `tests/` | `unit`, `spark`, `integration`, `fixtures` (real recorded Binance data) |
| `docs/` | [data model](docs/data_model.md), [data sources](docs/data_sources.md), [decisions](docs/adr/README.md), [runbooks](docs/runbooks/README.md), [evidence](docs/evidence/README.md), [cost](docs/cost.md), [100×](docs/scaling_100x.md), [AWS](docs/aws_mapping.md), [the brief](docs/PROJECT_BRIEF.md) |

## License

MIT, see [LICENSE](LICENSE).
