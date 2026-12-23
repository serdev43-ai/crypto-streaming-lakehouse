# 0004 — Producer connection, reconnect and delivery strategy

- Status: accepted
- Date: 2026-12-18

## Context and problem statement
The producer must stay connected to `wss://data-stream.binance.vision` for days. Binance (docs read 2026-12-18): a connection lives at most 24 h and may be closed earlier during upgrades; a `serverShutdown` event (combined stream `!serverShutdown`) arrives 10 minutes before a planned disconnect; the server pings every 20 s and drops clients that do not pong within a minute; limits are 5 incoming messages/s per connection, 1024 streams per connection and 300 connection attempts per 5 minutes per IP. Each reconnect can lose trades, and an overlapping connection delivers them twice.

## Decision drivers
No silent loss, no duplicates on Kafka, stay within Binance limits, explainable code.

## Decision outcome
- **Library:** `websockets` (asyncio). It answers server pings automatically and sends its own ping every 20 s (pong timeout 20 s), which detects half-open TCP links. aiohttp would add an HTTP stack we do not need.
- **One combined-stream URL per shard**, streams in the URL (no subscribe messages, so the only incoming messages are pongs). 15 symbols × 2 streams = 30 streams = one shard; `shard()` splits at 1024.
- **Read timeout 30 s**: no data frame for 30 s means the session is dead even if pings still work.
- **Backoff:** exponential with full jitter, base 1 s, cap 60 s. It resets only after a session stayed up for 60 s, so a link that connects and drops immediately keeps backing off instead of looping (protects the 300 attempts / 5 min limit).
- **Rotation: make-before-break.** At 23 h 50 min, or immediately on a `serverShutdown` notice, a second session is opened; the old one is closed only after the new one delivered its first frame. If the new one cannot connect, the old one keeps running and rotation is retried after a backoff.
- **Overlap dedup and gap detection by trade id** (`TradeSequencer`): Binance trade ids increase by 1 per symbol. The producer keeps the highest id per symbol plus the id ranges still missing. Lower ids are accepted only if they fill a missing range, otherwise dropped as duplicates (`producer_duplicates_dropped_total`). A range still missing after a 5 s grace period is reported once: metric `producer_trade_id_gaps_total{symbol}`, a structured `gap` log line, and a line in `/data/gaps/gaps.jsonl` (volume). Memory is O(open gaps), not O(trades). Quotes (`bookTicker`) only move forward by update id; their ids skip by design, so there is no gap detection for quotes.
- **Gap log as a JSONL file, not a topic.** The Phase 5 backfill reads it; a file is simpler to inspect and needs no extra schema. Trade-off: it lives on one host volume; at 100× it would become a compacted topic.
- **Kafka delivery:** `enable.idempotence=true`, `acks=all`, `linger.ms=20`, `compression.type=zstd`, key = symbol. librdkafka retries without creating broker-side duplicates and keeps per-partition order.
- **Back-pressure:** reader → bounded `asyncio.Queue(10 000)` → writer. A full queue blocks the reader (time measured in `producer_queue_full_wait_seconds_total`); a full librdkafka buffer makes the writer `poll()` and retry. Nothing is dropped silently.
- **DLQ:** frames that fail JSON parsing, validation or Avro serialisation go to `md.dlq.v1` with the raw payload and an error type; the loop never crashes on bad input.
- **Replay mode** (`PRODUCER_SOURCE=replay`): the same pipeline reads a recorded JSONL capture. Used in tests and as the fallback when Binance is unreachable.
- **Schemas are not auto-registered** (`auto.register.schemas=false`). The producer writes with the schema it was built with and refuses to start when that schema is not a registered version of the subject. Until Phase 7 it used `use.latest.version=true`, as the brief says. That is unsafe during a schema change: a producer restarted between registration and the Spark restart would write ids Spark does not know yet.

### Consequences
- Gap state is in memory: across a producer restart the first trade per symbol starts a new sequence; such gaps are found downstream by the silver completeness check (Phase 5).
- The exact `serverShutdown` frame was taken from the docs, not observed live; detection is a substring test, so a format change still triggers rotation.

## Evidence
Live run against Binance with a forced rotation after 10 s ([evidence](../evidence/producer_live_smoke_2026-12-18.txt)): the new session connected 1 s after rotation started, the old one finished closing 5 s later (close handshake timeout), 0 duplicate trades and no open gaps across the overlap.

Unit tests in `tests/unit/test_ws_supervisor.py` run a local fake server that replays the real fixture: server drop → reconnect with no duplicate trades; silent link → `read_timeout`; rotation → two sessions open at once, then one; `serverShutdown` → early rotation; unreachable host → backoff until stopped.
