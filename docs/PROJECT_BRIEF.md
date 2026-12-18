# Project brief (condensed)

The brief is a hypothesis; reality wins. When the real API, image or library differs, adapt and record an ADR.

## Pitch and consumer
A real-time market-data lakehouse that ingests live Binance spot trades and best bid/ask quotes for ~15 USDT pairs, loses nothing and duplicates nothing across failures, and serves both sub-second dashboards (ClickHouse + Grafana) and historical analytics (Iceberg) from the same stream.

Consumer: a small quant/research desk and its ops engineer. Questions (each maps to a gold table or a dashboard panel):

| # | Question | Answered by |
|---|---|---|
| Q1 | 1m / 5m OHLCV, VWAP, trade count per symbol, live and historical | `gold.ohlcv_1m`, `gold.ohlcv_5m`, Market Live |
| Q2 | Bid/ask spread (abs, bps), 1m avg/max, blow-outs | `gold.spread_1m`, Market Live |
| Q3 | Anomalies now: price z-score, volume spike, spread blow-out | `gold.anomalies_1m` |
| Q4 | Taker-buy vs taker-sell volume share per minute | `gold.ohlcv_1m.taker_buy_volume` |
| Q5 | Pipeline health: events/s, reconnects, lag, watermark delay, late/DLQ, e2e latency | Prometheus, Pipeline Health |
| Q6 | Do streamed 1m candles reconcile with Binance's official klines? | `gold.reconciliation_daily` + report |

## Hard constraints
- $0: no paid services, nothing needing a card. Local Docker Compose; public GitHub + Actions free tier.
- Apple Silicon. Profile `lite` (default) fits the measured Docker VM memory with explicit `mem_limit` on every service; `full` may use more. Every image must have linux/arm64; CI runs on x86_64, so keep images multi-arch.
- Binance public market data only: WS `wss://data-stream.binance.vision`, REST mirror `https://data-api.binance.vision`, dumps `https://data.binance.vision`. Respect connection/message/stream limits. No keys, no orders.
- Never fabricate data, metrics, benchmark numbers or screenshots. Unmeasured = `TODO: measure`. Raw outputs under `docs/evidence/`.
- No real AWS account: the AWS path is `terraform validate` + `plan` with fake creds + `terraform test` mocks; LocalStack only where its free tier really works. Plan-only parts are labelled.

## Architecture (target)
```
Binance WS (trade + bookTicker, combined stream)
  │ async producer: ping/pong, 24h make-before-break rotation, backoff+jitter, gap detection by trade id, DLQ
  ▼
Redpanda (Kafka API) + Schema Registry (Avro, BACKWARD)
  topics: md.trades.v1 (key=symbol), md.quotes.v1 (key=symbol), md.dlq.v1, md.trades.backfill.v1
  │ Spark Structured Streaming            │ ClickHouse Kafka engine (AvroConfluent) → MVs
  ▼                                       ▼
Iceberg on S3-compatible store (REST)   ClickHouse serving tables (ReplacingMergeTree / AggregatingMergeTree)
  bronze.trades_raw / quotes_raw
  silver.trades / quotes (+ *_rejected)
  gold.ohlcv_1m / ohlcv_5m / spread_1m / anomalies_1m
  │                                       │
  ▼                                       ▼
Trino (optional, ad hoc + time travel)  Grafana (Market Live + Pipeline Health) ← Prometheus
Batch: offset replay, data.binance.vision backfill, Iceberg maintenance, late re-aggregation, reconciliation, DQ — scheduled by a light orchestrator.
AWS mirror (plan-only): S3, Glue Catalog + Iceberg tables, Athena, MSK Serverless, IAM.
```

## Stack (pin exact versions; matrix in ADR 0002)
Python 3.12, uv, ruff, mypy strict, pytest (+asyncio, cov), pre-commit, structlog · producer: asyncio + `websockets`, `confluent-kafka` AvroSerializer, pydantic v2, prometheus_client · Redpanda single node + Console · Avro schemas (TopicNameStrategy, BACKWARD, no auto-register in prod) · Spark Structured Streaming (official `apache/spark` image; jars `spark-sql-kafka`, `spark-avro`, `iceberg-spark-runtime`, `iceberg-aws-bundle`, Scala 2.13) · Iceberg REST catalog with persistent state (Lakekeeper / Nessie / REST fixture on JDBC — ADR) · S3 store: pinned last MinIO tag (dev only) or SeaweedFS/Garage (ADR) · optional Trino · ClickHouse · Prometheus + Grafana + kminion · Dagster/Prefect or a minimal scheduler (ADR) · Terraform/OpenTofu, tflint, `terraform test` · optional kind + Helm.

## Data model (verify all field names against recorded real messages)
- Kafka `md.trades.v1` TradeV1 {symbol, trade_id, price, qty, trade_time, event_time, buyer_is_maker, ingest_ts, producer_id, source ws|dump, schema_version}; 6 partitions, 7-day retention.
- Kafka `md.quotes.v1` QuoteV1 {symbol, update_id, bid_px, bid_qty, ask_px, ask_qty, ingest_ts, producer_id}. Spot bookTicker has no event time → `ingest_ts` is the quote's event time (ADR).
- Kafka `md.dlq.v1` envelope {raw_payload, error_type, error_message, stage producer|spark, stream, ts}.
- `bronze.*_raw`: one Kafka record; key (topic, partition, offset); append-only; partition days(trade_time).
- `silver.trades`: one trade, key (symbol, trade_id), dedup via foreachBatch MERGE; quote_qty, side, late flag; rejects → `silver.trades_rejected`. `silver.quotes`: key (symbol, update_id), spread, spread_bps, mid; crossed books rejected.
- `gold.ohlcv_1m/5m`: (symbol, window_start); open/close by (trade_time, trade_id) ordering, high, low, volume, quote_volume, vwap, trade_count, taker_buy_volume, is_final. `gold.spread_1m`, `gold.anomalies_1m` (rolling stats computed in foreachBatch against recent gold).
- ClickHouse: md.trades ReplacingMergeTree(ingest_ts) ORDER BY (symbol, trade_id) TTL 30d; ohlcv, quotes_latest, anomalies; FINAL / argMax where duplicates matter.

## Engineering standards
Idempotency everywhere (replays never duplicate) · effectively-once: offsets only in Spark checkpoints, atomic Iceberg commits, MERGE on natural keys; producer `enable.idempotence=true`, `acks=all` · event-time watermark 30 s; late events counted, kept in bronze/silver, fixed by a late re-aggregation batch · config via env + pydantic-settings, complete `.env.example` · JSON logs with correlation fields · unit, integration and Spark tests, coverage ≥ 80% on `src/csl` excluding Spark entrypoints · `make help` documents every target · conventional commits, generated CHANGELOG.

## Phases
1. Scaffolding, tooling, CI, real recorded WS sample + dump slice, data source notes.
2. Compose `lite`: Redpanda + SR + Console + topic init; Avro schemas + registration; resilient async producer (rotation, backoff, gap detection, DLQ, metrics, replay mode); fake WS + integration tests; ADRs 0003–0005.
3. S3 store + Iceberg REST catalog + Spark image; Iceberg DDL; bronze + silver streaming with MERGE dedup and DLQ; listener metrics on :8001; Spark tests; optional Trino; ADRs 0006–0007.
4. Gold 1m/5m OHLCV, spread, anomalies; late re-aggregation job; ClickHouse Kafka engine + MVs + idempotent gold sink; e2e latency; `make verify-gold`, `make verify-serving`; ADRs 0008–0009.
5. Offset replay, dump backfill with checksum + manifest, reconciliation vs klines, Iceberg maintenance, (optional) partition evolution, time travel, DQ checks, orchestration; ADRs 0010–0012.
6. Prometheus scrape + alert rules, Grafana Market Live + Pipeline Health provisioned from repo, docs/metrics.md, `make demo`.
7. Drills with evidence (Spark kill, schema break 409, WS chaos, poison pill, optional broker restart / store down), runbooks, Terraform AWS module (plan-only env, mocks, CI), optional LocalStack.
8. (Optional) kind + Helm with pod-kill drill.
9. Final README (GIF, guarantees, failure & backfill story, cost, 100x, trade-offs), indexes, interview notes, v1.0.0.

## Definition of done (project)
`git clone && cp .env.example .env && make up` brings the pipeline to green in ~5 min on an arm64 laptop; `make demo` shows data flowing; Grafana shows candles, spreads, anomalies and pipeline health; gold queryable with time travel; drills documented with SQL proof (0 duplicates, 0 offset holes); incompatible schema rejected; replay and backfill idempotent; reconciliation within documented tolerance; CI green (lint, types, unit, integration smoke, terraform); README complete with real numbers only.
