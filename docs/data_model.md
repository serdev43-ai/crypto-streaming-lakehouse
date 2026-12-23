# Data model

The definitions are in [`sql/iceberg_ddl`](../sql/iceberg_ddl) (Iceberg) and [`sql/clickhouse`](../sql/clickhouse) (serving). This page says what one row means, what makes it unique, and who writes it. Field names of the source are in [data_sources.md](data_sources.md).

Everywhere: prices and quantities are `DECIMAL(28,8)`, parsed from the exchange's strings and never a float; times are UTC.

## Iceberg

| Table | One row is | Unique by | Partition | Written by |
|---|---|---|---|---|
| `bronze.trades_raw`, `bronze.quotes_raw` | one Kafka record, with the original bytes | topic, partition, offset | day of the trade / of arrival | stream, append |
| `bronze.trades_dump` | one trade from a Binance daily file | symbol, trade id | file date, symbol | backfill, overwrites a whole file |
| `bronze._backfill_manifest` | one loaded file with its sha256 | symbol, date, sha256 | none | backfill |
| `silver.trades` | one trade | `symbol, trade_id` | day of the trade | stream and backfill, insert-only MERGE |
| `silver.quotes` | one change of the best bid or ask | `symbol, update_id` | day of arrival | stream, insert-only MERGE |
| `silver.trades_rejected`, `silver.quotes_rejected` | one record that broke a rule, with the reason | topic, partition, offset | day of rejection | stream |
| `gold.ohlcv_1m`, `gold.ohlcv_5m` | one candle | `symbol, window_start` | day | stream and batch, MERGE |
| `gold.spread_1m` | spread statistics of one minute | `symbol, window_start` | day | stream and batch, MERGE |
| `gold.anomalies_1m` | the anomaly rules applied to one final minute | `symbol, window_start` | day | stream, MERGE |
| `gold.reconciliation_daily` | our day against the official candles | run, day, symbol | none | batch |
| `gold.dq_results` | one result of one quality check | run, check | day | batch |

Iceberg does not enforce uniqueness. It follows from the MERGE conditions, and `make verify-gold`, `make dq` and `make drill-proof` check it.

### Columns that need an explanation
| Column | Meaning |
|---|---|
| `bronze.*.decode_ok`, `raw_value` | A record Avro cannot decode is kept with its bytes, and also sent to the dead-letter topic |
| `silver.trades.side` | The taker's side: `buy` when the buyer was not the maker |
| `silver.trades.source` | `ws` live, `replay` recorded, `dump` daily file |
| `silver.trades.is_late` | The trade arrived later than the allowed lateness (30 s) |
| `silver.quotes.ingest_ts` | Binance sends no time with quotes, so quotes use the time of arrival |
| `gold.*.is_final` | The minute is over by at least 30 s of event time. Never goes back to false |
| `gold.*.updated_at` | Time of the last computation; the version in ClickHouse |

Open and close follow `(trade_time, trade_id)`: several trades can share one millisecond.

### Why partitions by day only
Fifteen symbols would give fifteen times as many small files for the same data. Silver is sorted by symbol instead, so a query for one symbol skips most of a file. [`demo_partition_evolution`](evidence/demo_partition_evolution.txt) shows how a symbol partition is added later without rewriting old files.

## ClickHouse (`md`)

| Table | Fed by | Engine | Kept |
|---|---|---|---|
| `trades` | Kafka, by ClickHouse itself | ReplacingMergeTree by `symbol, trade_id` | 3 days |
| `quotes` | Kafka | MergeTree, no deduplication | 1 day |
| `quotes_latest` | Kafka | ReplacingMergeTree by `symbol` | newest only |
| `ohlcv_1m`, `ohlcv_5m`, `spread_1m`, `anomalies_1m` | Spark | ReplacingMergeTree by `symbol, window_start`, version `updated_at` | no limit |
| `ohlcv_1m_live` | view on `trades` | candles of the last two hours, including the unfinished minute | |
| `kafka_errors` | Kafka | messages ClickHouse could not parse | 7 days |

ReplacingMergeTree removes duplicates when it merges parts, some time later. Queries therefore read with `FINAL`. The copy for the long term is Iceberg.

## Kafka topics

| Topic | Key | Partitions |
|---|---|---|
| `md.trades.v1`, `md.quotes.v1` | symbol, so that one symbol keeps its order | 6 |
| `md.dlq.v1` | stream | 1 |

Avro, compatibility `BACKWARD`; the schemas are in [`schemas/avro`](../schemas/avro). Changing one: [runbook](runbooks/schema_change.md).
