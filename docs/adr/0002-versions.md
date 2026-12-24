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
| astral-sh/setup-uv | v10.4.2 (only full versions are published, there is no `v10` tag) |

## Python (Phase 2)

| Package | Version | Role |
|---|---|---|
| confluent-kafka[avro,schemaregistry] | 2.16.2 (librdkafka 2.16.0) | Kafka producer, Avro serde, Schema Registry client |
| fastavro | 1.14.0 | Avro encoding (pulled in by confluent-kafka) |
| prometheus-client | 0.27.0 | `/metrics` |

## Containers

| Image | Tag | arm64 | Checked | Used for |
|---|---|---|---|---|
| redpandadata/redpanda | v26.3.2 | yes (multi-arch) | Docker Hub, 2026-12-18 | broker, Schema Registry, topic init (`rpk`) |
| redpandadata/console | v3.15.0 | yes (multi-arch) | Docker Hub, 2026-12-18 | topic/schema browser |
| python | 3.12.16-slim-trixie | yes (multi-arch) | Docker Hub, 2026-12-18 | producer runtime base |
| ghcr.io/astral-sh/uv | 0.14.0 | yes (pulled linux/arm64) | PyPI latest uv, 2026-12-18 | dependency install in the producer build stage |

| dxflrs/garage | v2.6.0 | yes (multi-arch) | Docker Hub, 2026-12-18 | S3-compatible object store (ADR 0006) |
| quay.io/lakekeeper/catalog | v0.15.3 | yes (multi-arch) | quay.io, 2026-12-18 | Iceberg REST catalog (ADR 0006) |
| postgres | 17.7-alpine | yes (multi-arch) | Docker Hub, 2026-12-18 | Lakekeeper state |
| clickhouse/clickhouse-server | 26.8.70.13 | yes (multi-arch) | Docker Hub, 2026-12-20 | serving layer (ADR 0009). LTS on purpose; the newest stable was 26.12.1 |
| prom/pushgateway | v1.11.5 | yes (multi-arch) | Docker Hub, 2026-12-22 | metrics of batch jobs (Phase 5) |
| prom/prometheus | v3.13.7 | yes (multi-arch) | Docker Hub, 2026-12-22 | metrics and alerts (ADR 0013). LTS on purpose; the newest was 3.17.0 |
| grafana/grafana | 13.4.1-slim | yes (multi-arch) | Docker Hub, 2026-12-22 | dashboards (ADR 0013) |
| Grafana plugin `prometheus` | 13.3.2 | yes | Grafana catalog, 2026-12-22 | data source, not bundled in the slim image |
| Grafana plugin `grafana-clickhouse-datasource` | 4.26.0 | yes | Grafana catalog, 2026-12-22 | data source |
| public.ecr.aws/amazonlinux/amazonlinux | 2023-minimal | yes (multi-arch) | ECR Public, 2026-12-23 | base of the AWS Emulator image (test only) |
| AWS Emulator | 1.0.1367-1 | yes (aarch64 RPM) | downloads.aws.com, 2026-12-23 | `make tf-emulator` (ADR 0014); sha256 pinned in `scripts/tf_emulator.sh` |
| Terraform | 1.17.3 | yes | releases.hashicorp.com, 2026-12-23 | AWS mirror |
| Provider hashicorp/aws | 6.75.0 | yes | registry.terraform.io, 2026-12-23 | pinned in `.terraform.lock.hcl` |
| ghcr.io/terraform-linters/tflint | v0.66.0 | yes (multi-arch) | GitHub, 2026-12-23 | Terraform linter; AWS rules 0.50.0 in CI |

## Spark ↔ Iceberg matrix (Phase 3)

| Item | Version | Why this one |
|---|---|---|
| Apache Spark (PySpark from PyPI) | 4.1.4, Scala 2.13 | newest Spark line Iceberg 1.12.0 ships a runtime for (runtimes exist for 4.0 and 4.1 only, not 4.2/4.3) |
| Apache Iceberg | 1.12.0 | latest release; `iceberg-spark-runtime-4.1_2.13` + `iceberg-aws-bundle` |
| Java | OpenJDK 21.0.13 (Debian trixie `openjdk-21-jre-headless`) | supported by Spark 4.1; packaged in the same base image as the producer |
| Python in the Spark image | 3.12.16 | same as the package; see finding below |
| spark-sql-kafka-0-10 / token-provider | 4.1.4 | must equal the Spark version |
| kafka-clients / commons-pool2 | 3.9.1 / 2.12.1 | the versions spark-sql-kafka 4.1.4 declares in its POM |
| spark-avro | 4.1.4 | `from_avro` for the Confluent-framed values |
| py4j | 0.10.9.9 | pulled in by pyspark (uv.lock) |

All seven jars are downloaded at image build time with `ADD --checksum=sha256:…`; each sha256 was computed from a Maven Central download whose published `.sha1` matched (2026-12-18).

Findings (2026-12-18):
- The official `spark:4.1.4-scala2.13-java21-python3-ubuntu` image is Ubuntu 22.04 with **Python 3.10**; the package needs 3.12. The Spark image is therefore `python:3.12.16-slim-trixie` + JRE 21 + `pyspark==4.1.4` from `uv.lock`, so the PySpark version and the Spark version in the image are the same artefact by construction.
- Pulling `ghcr.io/astral-sh/uv` hung repeatedly on this host; the Spark image installs `uv==0.14.0` with pip instead (same version as the producer image).
- `ADD <url>` writes files as `root:root 0600`; the jars are copied into the runtime stage with `--chmod=755` or Spark (running as uid 10001) cannot read them and fails with `ClassNotFoundException: org.apache.iceberg.spark.SparkCatalog`.

Phase 4 adds `clickhouse-connect` 1.14.0 (HTTP client for the gold sink) to the Spark image.

Phase 5 adds `supercronic` v0.2.52 to the Spark image: a static binary from its GitHub release, arm64 and amd64, both pinned by sha256 (2026-12-22; ADR 0012).

Grafana and Prometheus follow in Phase 6.

## Consequences
- Upgrades are deliberate: bump, run `make lint test test-int`, update this table.
- The Spark ↔ Iceberg matrix (Phase 3) is the riskiest part; it gets its own rows with links to the Iceberg multi-engine support page.
