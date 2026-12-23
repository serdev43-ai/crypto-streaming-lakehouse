# Drill: breaking and compatible schema changes

`make drill-schema-break`, 2026-12-23 08:38:20 UTC

08:38:20 UTC · v1 registered in the drill subject, schema id 1

## Breaking changes

```
POST http://localhost:8081/subjects/drill.trades.083820-value/versions   (rename price to px)
HTTP 409  Schema being registered is incompatible with an earlier schema for subject "drill.trades.083820-value", details: [{errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'px' at path '/fields/2' in the new schema has no default value and is mis
```

```
POST http://localhost:8081/subjects/drill.trades.083820-value/versions   (new required field)
HTTP 409  Schema being registered is incompatible with an earlier schema for subject "drill.trades.083820-value", details: [{errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'exchange' at path '/fields/11' in the new schema has no default value and
```

```
POST http://localhost:8081/subjects/drill.trades.083820-value/versions   (trade_id long to string)
HTTP 409  Schema being registered is incompatible with an earlier schema for subject "drill.trades.083820-value", details: [{errorType:'TYPE_MISMATCH', description:'The type (path '/fields/1/type') of a field in the new schema does not match with the old schema', additi
```

08:38:20 UTC · A producer image with the renamed field refuses to start

```
$ docker compose --project-directory . -f compose/docker-compose.yml -p csl --profile lite run --rm --no-deps -e KAFKA_BOOTSTRAP=127.0.0.1:1 -v ./data/tmp41048q5o:/app/schemas/avro:ro producer 2>&1 | grep -vE 'Container|^ *$'; exit ${PIPESTATUS[0]}
{"logger_name": "csl.producer.main", "error": "this build's 'trade' schema is not a registered version of 'md.trades.v1-value'; run `make schemas-check`, then `make schemas-register`", "event": "schema_not_registered", "level": "error", "timestamp": "2026-12-23T08:38:21.666473Z"}
[exit 1]
```

08:38:22 UTC · The check that CI runs fails on the same file

```
$ uv run python -m csl.common.schemas compat --baseline schemas/avro --candidate data/tmp41048q5o 2>&1
INCOMPATIBLE: trade
1 incompatible
[exit 1]
```

## Compatible change: a new optional field

```
POST http://localhost:8081/subjects/drill.trades.083820-value/versions   (optional field exchange)
HTTP 200  schema id 6, version 2
```

08:38:22 UTC · 3 messages written with v1

08:38:22 UTC · 3 messages written with v2

### ClickHouse

```
CREATE TABLE md.drill_trades (symbol String, trade_id Int64, price Decimal(28, 8)) ENGINE = ReplacingMergeTree ORDER BY (symbol, trade_id);
CREATE TABLE md.drill_queue (symbol String, trade_id Int64, price Decimal(28, 8)) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'drill.trades.083820', kafka_group_name = 'drill.trades.083820', kafka_format = 'AvroConfluent', format_avro_schema_registry_url = 'http://redpanda:8081', kafka_flush_interval_ms = 1000, kafka_handle_error_mode = 'stream';
CREATE MATERIALIZED VIEW md.drill_mv TO md.drill_trades AS SELECT symbol, trade_id, price FROM md.drill_queue WHERE length(_error) = 0;
```

08:38:22 UTC · Tables that do not know the new field read both versions

```
SELECT count() FROM md.drill_trades

6
```

```
DROP VIEW md.drill_mv SYNC;
DROP TABLE md.drill_queue SYNC;
ALTER TABLE md.drill_trades ADD COLUMN exchange LowCardinality(Nullable(String));
CREATE TABLE md.drill_queue (symbol String, trade_id Int64, price Decimal(28, 8), exchange Nullable(String)) ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'drill.trades.083820', kafka_group_name = 'drill.trades.083820', kafka_format = 'AvroConfluent', format_avro_schema_registry_url = 'http://redpanda:8081', kafka_flush_interval_ms = 1000, kafka_handle_error_mode = 'stream';
CREATE MATERIALIZED VIEW md.drill_mv TO md.drill_trades AS SELECT symbol, trade_id, price, exchange FROM md.drill_queue WHERE length(_error) = 0;
```

08:38:25 UTC · 3 messages written with v2

```
SELECT exchange, count() FROM md.drill_trades FINAL GROUP BY exchange ORDER BY exchange

binance	3
\N	6
```

### Spark and Iceberg

```
$ docker exec csl-batch-1 flock /tmp/csl-batch.lock python -m csl.batch.demos schema-evolution --topic drill.trades.083820 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}
-- A table as it is today
SELECT count(*) AS data_files, sum(record_count) AS rows FROM demo.trades_schema_evolution.files;
+----------+-----+
|data_files|rows |
+----------+-----+
|1         |20000|
+----------+-----+


-- New optional column: only metadata changes, no file is rewritten
ALTER TABLE demo.trades_schema_evolution ADD COLUMN exchange STRING;

-- The same files
SELECT count(*) AS data_files, sum(record_count) AS rows FROM demo.trades_schema_evolution.files;
+----------+-----+
|data_files|rows |
+----------+-----+
|1         |20000|
+----------+-----+


-- Schema ids of drill.trades.083820: [1, 6]

-- Both versions decode with the newest schema; v1 has no exchange
SELECT schema_id, decode_ok, exchange, count(*) AS messages FROM from_kafka GROUP BY ALL ORDER BY schema_id;
+---------+---------+--------+--------+
|schema_id|decode_ok|exchange|messages|
+---------+---------+--------+--------+
|1        |true     |NULL    |3       |
|6        |true     |binance |6       |
+---------+---------+--------+--------+


-- Written to the evolved table
INSERT INTO demo.trades_schema_evolution (symbol, trade_id, price, qty, trade_time, exchange) SELECT symbol, trade_id, price, qty, trade_time, exchange FROM from_kafka;

-- Rows from before the change read as NULL
SELECT exchange, count(*) AS rows FROM demo.trades_schema_evolution GROUP BY exchange ORDER BY exchange;
+--------+-----+
|exchange|rows |
+--------+-----+
|NULL    |20003|
|binance |6    |
+--------+-----+
```

08:39:27 UTC · Drill topic, subject and tables removed

## Alerts during the drill

```
08:38:20  BatchJobFailed: firing
08:38:20  DQCheckFailed freshness_market_s: firing
08:38:20  DQCheckFailed freshness_slowest_symbol_s: firing
08:38:20  DQCheckFailed trade_id_gap_ratio: firing
08:38:20  TargetDown: pending
08:38:25  TargetDown: resolved
08:38:30  EventTimeDelayHigh gold_quotes: pending
08:38:45  EventTimeDelayHigh gold_trades: pending
08:39:00  EventTimeDelayHigh gold_quotes: resolved
08:39:00  EventTimeDelayHigh gold_trades: resolved
```

## Result

PASSED
