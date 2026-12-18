# Changelog

All notable changes, grouped by phase. Format follows [Keep a Changelog](https://keepachangelog.com/); commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## [Unreleased]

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
