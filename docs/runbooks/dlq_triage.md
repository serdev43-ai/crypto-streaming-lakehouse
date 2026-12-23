# Dead-letter topic

`md.dlq.v1` holds everything that could not be processed, with the reason. Normal is zero, so one record already raises `DLQRateHigh`. The stream itself does not stop.

## Symptoms
- `DLQRateHigh`; Pipeline Health: "Dead-letter topic".

## Diagnosis
What is in there, and could it be sent back? A dry run, it sends nothing:
```bash
make dlq-redrive
```

| stage / error_type | Meaning | Next step |
|---|---|---|
| `spark` / `avro_decode`, unknown `schema_id` | A producer with a newer schema, Spark not restarted | Restart Spark, then redrive: [schema_change](schema_change.md) |
| `spark` / `avro_decode`, `schema_id=null` | Not Confluent Avro: somebody else writes to our topic | Find the writer. Do not redrive |
| `producer` / `json` or `validation` | Binance changed or broke a message | Compare `raw_payload` with `docs/data_sources.md`, fix the parser, redrive |
| `producer` / `serialization` | The record does not fit our schema | Fix the code, redrive |

ClickHouse reads Kafka itself and keeps its own list:
```bash
make ch q="SELECT topic, partition, offset, substring(error, 1, 100) AS error FROM md.kafka_errors ORDER BY topic, partition, offset DESC LIMIT 10"
```

Every undecodable record also stays in bronze with its bytes (`decode_ok = false`, `raw_value`).

## Fix
First the cause, then send the records back:
```bash
make dlq-redrive APPLY=1
```

- Records that still cannot be decoded are skipped, otherwise they would come back for ever.
- A consumer group remembers the position, so a second run sends nothing twice. A run with other filters has its own group.
- Trades are deduplicated downstream. Quotes are skipped unless `--include-quotes` is given.

## Verification
A dry run says `nothing new in the dead-letter topic`, and:
```bash
make verify-serving
```

Messages from `make drill-poison-pill` contain `csl-drill` and are ignored by this check.
