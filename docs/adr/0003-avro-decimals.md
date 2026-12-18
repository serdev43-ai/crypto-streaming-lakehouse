# 0003 — Decimal representation in Avro

- Status: accepted
- Date: 2026-12-18

## Context and problem statement
Binance sends prices and quantities as decimal strings with 8 decimal places (`"44082.77000000"`, see docs/data_sources.md). Floats would make VWAP and reconciliation against Binance's klines drift by rounding. The value must survive Kafka (Avro), Spark (`from_avro`), Iceberg and ClickHouse (`AvroConfluent`) without a lossy hop.

## Considered options
1. Avro `string` holding the decimal text.
2. Avro `bytes` with `logicalType: decimal`, `precision: 28`, `scale: 8`.
3. Avro `double`.

## Decision outcome
Option 2, `decimal(28, 8)` for `price`, `qty`, `bid_px`, `bid_qty`, `ask_px`, `ask_qty`.

- Every consumer gets a typed decimal: Spark maps it to `DecimalType(28,8)`, ClickHouse to `Decimal(28, 8)`, Python (fastavro) to `decimal.Decimal`. With strings each consumer would have to parse and could parse differently.
- Scale 8 matches the source exactly. A value with more than 8 decimals makes the serializer raise, and the router dead-letters the frame (`error_type=serialization`) instead of silently rounding.
- Precision 28 leaves 20 integer digits, far more than any spot price or quantity needs.
- `double` was rejected: binary floating point cannot represent most decimal prices exactly.

### Consequences
- Downstream arithmetic (`quote_qty = price * qty`, VWAP) needs wider types; silver widens to `DECIMAL(38, 18)` (Phase 3).
- If Binance ever publishes more than 8 decimals, the change is visible (DLQ + metric) and handled with a BACKWARD-compatible v2 schema.
- The parser refuses JSON numbers for prices (`csl.producer.messages.DecimalStr`), so a change of the payload format is also caught before Avro.
