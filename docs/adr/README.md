# Architecture decision records

One page per decision: the problem, the options, the choice, what it costs. A finding that contradicts the brief is recorded here too.

| ADR | About |
|---|---|
| [0001 Record architecture decisions](0001-record-architecture-decisions.md) | Why decisions are written down |
| [0002 Pinned versions and compatibility matrix](0002-versions.md) | What runs with what, and the checked arm64 images |
| [0003 Decimal representation in Avro](0003-avro-decimals.md) | Prices stay exact from the exchange's strings to the tables |
| [0004 Producer connection, reconnect and delivery strategy](0004-producer-reconnect-strategy.md) | 24 h connection limit, make-before-break rotation, gaps found by trade id |
| [0005 Redpanda instead of Apache Kafka for the local broker](0005-redpanda-vs-kafka.md) | One container instead of three JVMs; topics, keys, retention |
| [0006 Garage for object storage, Lakekeeper as the Iceberg REST catalog](0006-object-store-and-catalog.md) | What was checked before leaving MinIO; remote signing without keys in Spark |
| [0007 Silver reads bronze, checkpoints on a local volume, MERGE for dedup](0007-silver-source-and-checkpoints.md) | Bronze as the only reader of Kafka; exactly-once by MERGE |
| [0008 Gold recomputes touched windows and MERGEs them, no stateful aggregation](0008-gold-output-mode.md) | Late trades are never dropped, no state to lose |
| [0009 ClickHouse serving: two feeds, both safe to replay](0009-serving-layer-idempotency.md) | Two feeds, deduplication on read, and why ClickHouse is written before Iceberg |
| [0010 Historical dumps go into bronze and silver directly, not through Kafka](0010-backfill-path.md) | Daily files, the manifest, who may write when |
| [0011 Small files, snapshot expiry and damaged checkpoints](0011-small-files-and-snapshot-expiry.md) | 50 000 files to 5; expiry without running out of memory; repair of torn checkpoints |
| [0012 Cron in a container instead of an orchestrator; no Trino](0012-batch-scheduler.md) | Three independent jobs do not need an orchestrator |
| [0013 Prometheus and Grafana without extra exporters; alerts live in Prometheus](0013-observability.md) | Lag of a consumer that commits no offsets; metrics of the laptop's disk |
| [0014 AWS mirror: MSK Serverless, EMR Serverless, checked with an emulator](0014-aws-mirror.md) | Costs, the emulator, and what it found that a plan did not |
