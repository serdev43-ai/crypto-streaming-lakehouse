# Changelog

All notable changes, grouped by phase. Format follows [Keep a Changelog](https://keepachangelog.com/); commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## [Unreleased]

### Phase 2 — ingestion (in progress, 2026-12-18)
- Avro schemas `TradeV1`, `QuoteV1`, `DlqEnvelopeV1` (decimal(28,8) prices) and `make schemas-register` / `schemas-check` (BACKWARD, TopicNameStrategy).
- Async producer: combined-stream sessions with read timeout, full-jitter backoff, make-before-break rotation (24 h limit and `serverShutdown` notice), trade-id dedup and gap detection with a JSONL gap log, DLQ, idempotent Avro Kafka sink keyed by symbol, `/metrics` + `/healthz`, replay mode.
- Unit tests with a local fake Binance server (drop, silent link, rotation, shutdown notice, unreachable host) and an Avro round-trip; coverage 88 %.
- Live smoke run against Binance: 30 streams, one forced rotation, 0 duplicate trades.
- ADRs 0003 (decimals), 0004 (reconnect and delivery), 0005 (Redpanda, topic layout, retention).

### Phase 1 — scaffolding (2026-12-18)
- Python 3.12 project with uv, ruff, mypy (strict), pytest, pre-commit (incl. conventional commit check).
- Self-documenting Makefile; GitHub Actions CI (lint, types, unit tests with coverage summary, pre-commit).
- Typed settings (`csl.common.config`) and JSON logging (`csl.common.logging`).
- Real Binance fixtures: 90 s WebSocket recording (trade + bookTicker) and one full daily trades dump + 1m klines with checksums.
- Typed parsers for WS frames (`csl.producer.messages`) and dump CSVs (`csl.batch.dump_csv`) with tests.
- Docs: project brief, data source notes, ADR 0001 (ADRs) and 0002 (versions).
