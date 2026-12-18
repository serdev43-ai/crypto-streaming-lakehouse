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
| 3 | Object store + Iceberg REST catalog, Spark bronze/silver | next |
| 4 | Gold OHLCV/spread/anomalies, ClickHouse serving layer | — |
| 5 | Replay, historical backfill, maintenance, DQ, scheduling | — |
| 6 | Prometheus + Grafana dashboards, alerts | — |
| 7 | Failure drills, runbooks, Terraform AWS path | — |
| 8 | (optional) kind + Helm | — |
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
  G --> TR["Trino (optional)"]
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

| URL | What |
|---|---|
| http://localhost:8090 | Redpanda Console (topics, schemas) — 8090 because 8080 is usually taken by Airflow/Spark |
| http://localhost:8000/metrics, /healthz | producer metrics and health |
| localhost:19092 / http://localhost:8081 | Kafka API / Schema Registry |

Offline (Binance unreachable): set `PRODUCER_SOURCE=replay` in `.env` to feed the recorded capture through the same pipeline.

## RAM budget

The Docker VM on the development laptop has 7.65 GiB (measured with `docker info`), less than the 10–12 GB the plan assumed, so the `lite` profile is sized for it. Real `docker stats` numbers will replace the targets as services are added.

| Service | Profile | mem_limit | Measured (`make stats`, live traffic) |
|---|---|---|---|
| redpanda | lite | 1536 MiB | 247.6 MiB |
| redpanda-console | lite | 256 MiB | 28.6 MiB |
| producer | lite | 256 MiB | 50.3 MiB |
| topics-init, schemas-init | lite (one-shot) | 128 MiB each | exit after setup |
| **lite total so far** | | **2048 MiB** | **326.5 MiB** |

Raw output: [docs/evidence/docker_stats_phase2_2026-12-18.txt](docs/evidence/docker_stats_phase2_2026-12-18.txt). Spark, the object store, the Iceberg catalog and ClickHouse are added in Phases 3–4.

## Repo map

| Path | What |
|---|---|
| `src/csl/` | Python package: `common`, `producer`, `streaming`, `batch`, `quality` |
| `scripts/` | one-off tools (`record_ws_sample.py`) |
| `tests/` | `unit`, `integration`, `fixtures` (real recorded Binance data) |
| `docs/` | [project brief](docs/PROJECT_BRIEF.md), [data sources](docs/data_sources.md), [ADRs](docs/adr/) |

## License

MIT — see [LICENSE](LICENSE).
