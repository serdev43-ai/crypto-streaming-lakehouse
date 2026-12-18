# Fixtures

All fixtures are real data, never hand-written. See [docs/data_sources.md](../../docs/data_sources.md) for the field-by-field notes.

| File | Source | How it was made |
|---|---|---|
| `ws_sample.jsonl` | `wss://data-stream.binance.vision`, `btcusdt`, `solusdt`, `atomusdt` × `trade`, `bookTicker`, 2026-12-18 ~13:57 UTC | `make record-sample` (90 s, ≤ 83 lines per stream, frames stored byte-for-byte) |
| `dumps/ATOMUSDT-trades-2026-12-16.zip` + `.CHECKSUM` | data.binance.vision, whole file (223 KB, 17 978 rows) | `curl -O`, verified with `shasum -a 256 -c` |
| `dumps/ATOMUSDT-1m-2026-12-16.zip` + `.CHECKSUM` | data.binance.vision, whole file (1440 rows) | same |

ATOMUSDT was picked because it is the quietest of the 15 default symbols, so a full day stays far below the 2 MB fixture budget and no slicing was needed.
