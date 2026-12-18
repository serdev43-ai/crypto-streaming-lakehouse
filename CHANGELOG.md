# Changelog

All notable changes, grouped by phase. Format follows [Keep a Changelog](https://keepachangelog.com/); commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## [Unreleased]

### Phase 1 — scaffolding (2026-12-18)
- Python 3.12 project with uv, ruff, mypy (strict), pytest, pre-commit (incl. conventional commit check).
- Self-documenting Makefile; GitHub Actions CI (lint, types, unit tests with coverage summary, pre-commit).
- Typed settings (`csl.common.config`) and JSON logging (`csl.common.logging`).
- Real Binance fixtures: 90 s WebSocket recording (trade + bookTicker) and one full daily trades dump + 1m klines with checksums.
- Typed parsers for WS frames (`csl.producer.messages`) and dump CSVs (`csl.batch.dump_csv`) with tests.
- Docs: project brief, data source notes, ADR 0001 (ADRs) and 0002 (versions).
