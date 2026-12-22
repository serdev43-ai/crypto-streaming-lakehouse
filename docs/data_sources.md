# Data sources — what Binance really sends

Everything below was checked against real data on **2026-12-18**: a live WebSocket recording (`tests/fixtures/ws_sample.jsonl`, 419 lines, 90 s, `btcusdt`, `solusdt`, `atomusdt`) and one daily dump (`tests/fixtures/dumps/`). Where the official docs are quoted, the source is the Binance Spot API docs (`web-socket-streams.md` and the API CHANGELOG), read the same day.

## 1. WebSocket market streams

| Item | Value | Source |
|---|---|---|
| Endpoint | `wss://data-stream.binance.vision` — market data only, no user-data streams | docs; used by the recorder |
| Combined stream URL | `/stream?streams=btcusdt@trade/btcusdt@bookTicker/...` (lower-case symbols) | docs; recorder |
| Frame wrapper | `{"stream": "<name>", "data": {...}}` | recorded |
| Connection lifetime | at most 24 h; may drop earlier during upgrades; a `serverShutdown` event arrives 10 min before a planned disconnect (CHANGELOG 2026-06-09) | docs |
| Keep-alive | server sends a ping every **20 s**; no pong within 1 min → disconnect (changed from 3 min on 2025-01-28) | docs |
| Limits | 5 incoming messages/s per connection (pings, pongs and control messages count); 1024 streams per connection; 300 connection attempts per 5 min per IP | docs |
| Timestamps | milliseconds by default; `timeUnit=MICROSECOND` is opt-in | docs |

15 symbols × 2 streams = 30 streams, so one connection is enough (limit 1024). We never send subscribe messages (the URL carries the streams), so the 5 msg/s incoming limit only covers our pongs.

### `<symbol>@trade` (recorded)
```json
{"e":"trade","E":1797602250219,"s":"BTCUSDT","t":7049232722,"p":"44082.77000000","q":"0.00015000","T":1797602250219,"m":true,"M":true}
```

| Field | Type in JSON | Meaning | Our name |
|---|---|---|---|
| `e` | string `"trade"` | event type | — |
| `E` | int, epoch **ms** | event time | `event_time` |
| `s` | string, upper-case | symbol | `symbol` |
| `t` | int | trade id, increasing per symbol | `trade_id` |
| `p` | **string** decimal, 8 dp | price | `price` (Decimal) |
| `q` | **string** decimal, 8 dp | quantity | `qty` (Decimal) |
| `T` | int, epoch ms | trade time | `trade_time` |
| `m` | bool | buyer is the maker → the taker sold | `buyer_is_maker` |
| `M` | bool | documented as "ignore" | dropped downstream |

Differences from the brief: none in field names. The buyer/seller order ids `b`/`a` that older tutorials show are gone (removed per CHANGELOG 2024-06-11). In the sample `E − T` is 0–7 ms (median 0, 57 of 180 trades differ); windows use `T`, the trade time.

### `<symbol>@bookTicker` (recorded)
```json
{"u":105630759936,"s":"BTCUSDT","b":"44028.67000000","B":"1.46203000","a":"44028.68000000","A":"0.21821000"}
```

| Field | Meaning | Our name |
|---|---|---|
| `u` | order book update id | `update_id` |
| `s` | symbol | `symbol` |
| `b` / `B` | best bid price / qty (strings) | `bid_px` / `bid_qty` |
| `a` / `A` | best ask price / qty (strings) | `ask_px` / `ask_qty` |

**No event time and no `e` field** — confirmed both in the docs and in all 239 recorded quote frames. The producer stamps `ingest_ts` and quotes use it as their event time (ADR to follow in Phase 2).

Observed volume (90 s window): BTCUSDT and SOLUSDT filled the 83-line cap per stream within seconds; ATOMUSDT produced 14 trades and 73 quote updates. A first 60 s run saw 0 ATOMUSDT trades: quiet symbols can be silent for a minute, so "no trades for symbol" alerts need a threshold per symbol or a longer window.

## 2. REST market-data mirror

`https://data-api.binance.vision/api/v3/exchangeInfo?symbols=[...]` works without a key. All 15 default symbols were `status=TRADING`, `isSpotTradingAllowed=true` on 2026-12-18 ([evidence](evidence/exchange_info_2026-12-18.txt)). Rate limit reported by the endpoint: `REQUEST_WEIGHT` 6000/min.

## 3. Historical dumps — data.binance.vision

| Item | Value |
|---|---|
| Trades URL | `https://data.binance.vision/data/spot/daily/trades/{SYMBOL}/{SYMBOL}-trades-{YYYY-MM-DD}.zip` |
| Klines URL | `https://data.binance.vision/data/spot/daily/klines/{SYMBOL}/1m/{SYMBOL}-1m-{YYYY-MM-DD}.zip` |
| Checksum | same URL + `.CHECKSUM`, content `<sha256>  <file name>`; verified with `shasum -a 256 -c` |
| Format | one headerless CSV inside the zip |
| Publication delay | the 2026-12-16 ATOMUSDT trades CSV is stamped 2026-12-17 01:11; the BTCUSDT zip was last modified 2026-12-17 02:29 GMT; on 2026-12-18 the 12-17 files were already there → roughly 1–3 h after the UTC day ends. The 12-21 files of the traded symbols were published 02:39–02:46 UTC on 12-22; the daily job runs at 05:00 |
| Size | ATOMUSDT trades 2026-12-16: 223 KB zip, 17 978 rows; BTCUSDT same day: 39.7 MB zip. All 15 symbols for 2026-12-21: 7.36 M trades |

### Trades CSV (7 columns)
```
265237419,0.92800000,84.69000000,78.59232000,1797379208089022,True,True
```
`id, price, qty, quote_qty, time, is_buyer_maker, is_best_match`

**`time` is in microseconds** (16 digits), unlike the WebSocket stream (ms). `csl.batch.dump_csv.to_epoch_ms` detects the unit by magnitude. Booleans are the strings `True`/`False`. In the ATOMUSDT file the ids are contiguous for the whole day (first 265237419, last 265255396).

### Klines 1m CSV (12 columns)
```
1797379200000000,0.92800000,0.92900000,0.92700000,0.92700000,1226.76000000,1797379259999999,1138.42019000,14,280.58000000,260.46001000,0
```
`open_time, open, high, low, close, volume, close_time, quote_volume, trade_count, taker_buy_base_volume, taker_buy_quote_volume, ignore` — open/close times also in **microseconds**; 1440 rows per day. Used by the Phase 5 reconciliation.

## Fixtures

| File | What |
|---|---|
| `tests/fixtures/ws_sample.jsonl` | 419 raw frames exactly as received (`make record-sample`) |
| `tests/fixtures/dumps/ATOMUSDT-trades-2026-12-16.zip` (+ `.CHECKSUM`) | full real day, 17 978 trades |
| `tests/fixtures/dumps/ATOMUSDT-1m-2026-12-16.zip` (+ `.CHECKSUM`) | the matching official 1m klines |
