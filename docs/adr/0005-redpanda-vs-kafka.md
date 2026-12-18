# 0005 — Redpanda instead of Apache Kafka for the local broker

- Status: accepted
- Date: 2026-12-18

## Context and problem statement
The stack needs a Kafka-API broker and a Schema Registry on a laptop whose Docker VM has 7.65 GiB (ADR 0002), next to Spark, ClickHouse and the observability stack.

## Considered options
1. Apache Kafka (KRaft) + Confluent Schema Registry + a UI: three JVM services.
2. Redpanda single node (Kafka API, built-in Schema Registry and Admin API) + Redpanda Console.

## Decision outcome
Option 2: `redpandadata/redpanda:v26.3.2` with `--mode dev-container --smp 1 --memory 1G --overprovisioned`, `mem_limit` 1.5 GB, and `redpandadata/console:v3.15.0` (256 MB). Both images are multi-arch (amd64 + arm64, Docker Hub, 2026-12-18).

- One container instead of two JVMs for broker + registry; the memory ceiling is explicit (`--memory`).
- Wire-compatible: the producer uses `confluent-kafka` and the Confluent Avro serializer, so the same code runs against Apache Kafka or Amazon MSK by changing `KAFKA_BOOTSTRAP` and `SCHEMA_REGISTRY_URL`.
- `rpk` gives idempotent topic setup in a few lines (`compose/redpanda/init-topics.sh`).

### Topic layout
| Topic | Partitions | Key | Why |
|---|---|---|---|
| `md.trades.v1` | 6 | symbol | per-symbol order for gap detection and OHLC; 6 partitions let Spark read with up to 6 tasks while 15 symbols still spread out |
| `md.quotes.v1` | 6 | symbol | same |
| `md.trades.backfill.v1` | 6 | symbol | historical dumps, kept apart from live data (Phase 5) |
| `md.dlq.v1` | 1 | stream | low volume, order of failures is useful when triaging |

Retention 7 days, but capped at 256 MiB per partition with 32 MiB segments: the laptop has about 14 GB of free disk, and a byte cap fails safe (oldest data goes first) instead of filling the disk. Both values are env-configurable (`TOPIC_RETENTION_MS`, `TOPIC_RETENTION_BYTES`).

Measured input rate (two 20 s live runs, [evidence](../evidence/producer_live_smoke_2026-12-18.txt)): 10 662 and 19 964 quote updates, 1 588 and 3 232 trades for the 15 symbols, i.e. roughly 500–1000 quotes/s and 80–160 trades/s. At that rate the byte cap, not the 7 days, decides retention for `md.quotes.v1`: expect hours of quotes, days of trades. Bytes per record on disk: TODO: measure once the broker runs (`rpk topic describe -p`). Consequence: offset replay (Phase 5) is reliable for trades; for quotes only the last hours can be replayed, which is acceptable because quotes feed only the 1m spread aggregate.

### Consequences
- Redpanda dev-container mode trades durability tuning for low resource use; acceptable for a local stack, documented as such.
- Hot partition risk: BTCUSDT dominates volume and lives in one partition. Fine at 15 symbols; salting or more partitions is discussed in the "100x" notes.
