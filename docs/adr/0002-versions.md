# 0002 — Pinned versions and compatibility matrix

- Status: accepted (living document: every phase appends rows)
- Date: 2026-12-18

## Context and problem statement
Streaming stacks break on version mismatches (Spark ↔ Scala ↔ Iceberg runtime ↔ Java, Kafka client ↔ broker, Trino ↔ Iceberg REST). The project must build the same way months from now and on two architectures (arm64 laptop, x86_64 CI). The brief forbids `latest` tags.

## Decision
- Python dependencies: ranges in `pyproject.toml`, exact versions in `uv.lock`; CI installs with `uv sync --locked`. Dev tools are pinned exactly.
- Container images: exact tags (never `latest`), each checked for a `linux/arm64` variant before use; recorded below with the date checked.
- Each version below was looked up on PyPI / GitHub releases on the date shown.

## Host (development laptop)

| Item | Value | Checked |
|---|---|---|
| CPU | Apple Silicon (aarch64), 14 cores visible to Docker | `docker info`, 2026-12-18 |
| Docker | Docker Desktop, Engine 28.3.2, Compose v2.38.2 | 2026-12-18 |
| Docker VM memory | **7.65 GiB** (8 217 473 024 B) | 2026-12-18 |

The brief assumed 10–12 GB for Docker. With 7.65 GiB the `lite` profile target (≈ 8.3 GB) does not fit as written; Phase 2–4 budgets are re-planned against the measured VM size (README RAM table), and the Docker Desktop memory slider can be raised by the owner if needed.

## Python (Phase 1)

| Package | Version | Role |
|---|---|---|
| CPython | 3.12.13 | runtime (uv-managed) |
| uv | 0.11.6 (local) | deps + lockfile |
| websockets | 17.4 | WS client (recorder, producer) |
| httpx | 0.29.0 | REST / dump downloads |
| pydantic | 2.14.4 | message validation |
| pydantic-settings | 2.16.4 | config from env |
| structlog | 26.1.0 | JSON logs |
| ruff | 0.17.8 | lint + format |
| mypy | 2.5.0 | strict type checks |
| pytest / pytest-asyncio / pytest-cov | 9.2.0 / 1.5.0 / 7.1.0 | tests |
| pre-commit | 4.7.0 | hooks |

## pre-commit hooks and CI actions

| Item | Version |
|---|---|
| pre-commit/pre-commit-hooks | v6.0.0 |
| commitizen-tools/commitizen (commit-msg hook) | v4.20.1 |
| actions/checkout | v7 (latest release v7.0.1) |
| astral-sh/setup-uv | v10 (latest release v10.4.2) |

## Containers
Added from Phase 2 on (Redpanda, Console, object store, Iceberg catalog, Spark, ClickHouse, Grafana, Prometheus).

## Consequences
- Upgrades are deliberate: bump, run `make lint test test-int`, update this table.
- The Spark ↔ Iceberg matrix (Phase 3) is the riskiest part; it gets its own rows with links to the Iceberg multi-engine support page.
