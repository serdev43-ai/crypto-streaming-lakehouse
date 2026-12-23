# Changing an Avro schema

**Rule: consumers first, producer last.** Subjects are `BACKWARD` compatible, so a new schema must be able to read old records. Allowed: a new field with a default, or removing a field. Rejected with HTTP 409: renaming, a new field without a default, changing a type. The drill `make drill-schema-break` shows all of it.

Spark loads the registered versions when it starts. A record with a newer id is kept in bronze with `decode_ok = false` and goes to the dead-letter topic, but the stream does not stop.

## Order for a new optional field
1. Edit `schemas/avro/<name>.v1.avsc`. The new field: `"type": ["null", …], "default": null`.
2. Check it against the live registry and against `main` (CI runs the second one):
```bash
make schemas-check
```
```bash
make schemas-compat BASE=main
```
3. Add the column to the tables: `ALTER TABLE … ADD COLUMN` in Iceberg (metadata only, no file is rewritten) for bronze, then silver. Update `sql/iceberg_ddl` and run `make glue-tables`.
4. ClickHouse: a Kafka table cannot be altered, only replaced. Its offsets live in the broker, so nothing is skipped. Order: drop the materialized view, drop the queue table, `ALTER TABLE md.trades ADD COLUMN`, create queue and view with the new column.
5. Register, then restart Spark so that it knows the new id:
```bash
make schemas-register
```
```bash
docker restart csl-spark-streaming-1
```
6. Deploy the new producer last. It refuses to start (`schema_not_registered`) when step 5 was skipped.

## The producer was deployed too early
Trades with the unknown id are in the dead-letter topic. After the Spark restart:
```bash
make dlq-redrive ARGS="--stage spark"
```
```bash
make dlq-redrive APPLY=1 ARGS="--stage spark"
```

The first command only shows what would be sent. Quotes are skipped unless `--include-quotes` is given, because ClickHouse does not deduplicate them.

## A breaking change is really needed
New topic `md.trades.v2` with its own subject. The producer writes to both, consumers move one by one, then v1 is retired.

## Verification
```bash
curl -s localhost:8081/subjects/md.trades.v1-value/versions
```

Then no new undecodable records since the change:
```bash
make sql q="SELECT schema_id, decode_ok, count(*) FROM bronze.trades_raw WHERE kafka_ts > current_timestamp() - INTERVAL 1 HOUR GROUP BY ALL"
```
