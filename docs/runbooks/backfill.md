# Filling holes and failed quality checks

## Symptoms
- `DQCheckFailed`: see `make dq` or the panel "Data-quality checks". `BatchJobFailed`: a scheduled step ended with an error. `DQCheckStale`: no check for 30 minutes, so `csl-batch-1` is probably down.

## Which tool?

```mermaid
flowchart TD
  A[Data missing or wrong] --> B{Trades or quotes?}
  B -->|quotes| C{Still in Kafka?}
  C -->|no| D[Lost: there is no history]
  C -->|yes| E[The stream reads them: see consumer_lag_high]
  B -->|trades| F{In silver?}
  F -->|yes, gold is wrong| G[make reaggregate]
  F -->|yes, md.trades is wrong| H[make ch-replay]
  F -->|yes, candles in ClickHouse are wrong| G
  F -->|no| I{Still in Kafka?}
  I -->|yes| J[make replay]
  I -->|no| K{Day over, after 02:40 UTC?}
  K -->|yes| L[make backfill-gaps]
  K -->|no| M[Wait: the 05:00 job does it]
```

| Command | Reads | Writes | Repeat it? |
|---|---|---|---|
| `make replay FROM= TO=` | Kafka | silver, gold | safe |
| `make backfill-gaps DATE=` | Binance dump, only symbols with missing ids | bronze.trades_dump, silver, gold | safe |
| `make backfill SYMBOLS= START= END=` | Binance dumps | the same | safe, loaded files are skipped |
| `make reaggregate FROM= TO=` | silver | gold in Iceberg and ClickHouse, not the anomalies | safe |
| `make ch-replay SINCE=` | Kafka | ClickHouse trades | safe; never for quotes |

## Diagnosis
Which hours have holes? Trade ids are contiguous per symbol:
```bash
make sql q="SELECT symbol, date_trunc('HOUR', trade_time) AS hour, max(trade_id) - min(trade_id) + 1 - count(*) AS missing FROM silver.trades WHERE trade_time > current_timestamp() - INTERVAL 1 DAY GROUP BY 1, 2 HAVING missing > 0 ORDER BY missing DESC LIMIT 20"
```

An hour in which the producer was offline from start to end has no rows and does not appear here.

A failed step, with its output:
```bash
docker logs csl-batch-1 --since 6h 2>&1 | grep -E 'job=.* exit=[^0]'
```

## Notes
- After an outage `trade_id_gap_ratio` keeps failing until the dump is loaded. That is correct: the data really is missing.
- The jobs write next to the stream. `batch/guard.py` refuses ranges the stream has not passed.
- One Spark job at a time: scheduled jobs share a lock, manual ones do not. Do not start one at :05, :10, :20, :35 or :50.
- ClickHouse gets no dump rows. Its trades keep the hole, Iceberg is complete.

## Verification
```bash
make reconcile DATE=2026-12-22
```
```bash
make dq
```
