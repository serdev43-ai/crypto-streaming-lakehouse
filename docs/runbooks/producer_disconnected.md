# Producer is disconnected

**Impact.** Quotes of the outage are lost for good: Binance publishes no quote history. Trades come back with the daily dump, which appears around 02:40 the next day.

## Symptoms
- Market Live stands still, freshness checks fail.
- `ProducerDisconnected` (60 s without a connection) or `NoTradesForSymbol` (one symbol silent for 120 s while connected).
- Pipeline Health: "Binance connection", "Reconnects", "Seconds since the last message, by symbol".

## Diagnosis
```bash
curl -s localhost:8000/healthz
```
```bash
docker logs csl-producer-1 --since 15m 2>&1 | grep '"event": "ws_' | tail
```

| Log or state | Cause |
|---|---|
| `schema_not_registered`, container restarting | This build's Avro schema is not in the registry: [schema_change](schema_change.md) |
| `ws_connect_error` with `Name or service not known` | No network or DNS. A sleeping laptop does this too |
| `ws_connection_lost` or `ws_read_timeout`, then `ws_connected` | Short network loss, already over |
| `ws_connected`, but one symbol silent | Pair halted or delisted: check `exchangeInfo` on `data-api.binance.vision` |
| `kafka_delivery_failed` | The broker is the problem, not Binance |

## Fix
The producer reconnects by itself, with a growing delay of up to 60 s. Restart it only when the network is back and it still does not connect:
```bash
docker restart csl-producer-1
```

If Binance is unreachable for longer, `PRODUCER_SOURCE=replay` in `.env` plays a recorded capture. It is for demos only: the trades are old, so silver rejects or deduplicates them.

Missing trades are filled by the 05:00 job. To do it earlier (dumps of a day exist from about 02:40 the next day):
```bash
make backfill-gaps DATE=2026-12-22
```

## Verification
All official 1-minute candles of that day equal ours:
```bash
make reconcile DATE=2026-12-22
```

Real case: on 2026-12-22 the laptop lost its network at 22:00 for seven hours. The job of 2026-12-23 found the missing ids and ended with `21,600 of 21,600 minutes equal`.
