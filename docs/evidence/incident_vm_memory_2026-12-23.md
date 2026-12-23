# Incident: the Docker VM ran out of memory, 2026-12-23

Not a planned drill. A test run of another project (a Spark JVM of 1.7 GiB in a container without a memory limit) started on the same Docker VM while the stream was running and a drill had its second Spark JVM open.

| UTC | What happened |
|---|---|
| 08:02:59 | The Spark step of a schema drill died (exit 1) |
| 08:03:48 | Docker restarted `batch` |
| 08:03:50 | Docker restarted `spark-streaming` |
| 08:05–08:06 | Prometheus could not scrape six targets, `docker stats` took over 30 s |
| 08:06:29 | Stopped our own Grafana and `batch` to free memory; the other project was left alone |
| 08:07:44 | Docker restarted `spark-streaming` a second time |
| 08:07:58 | All six queries running, no manual repair |
| 08:12:11 | A third restart of `spark-streaming` (`docker inspect`: `restarts=3`), again while the other project's tests ran |
| 08:12:21 | All six queries running again |
| 09:40:17 | Restarted once more, under 0.1 GiB free, while the poison-pill drill waited for memory. Its proof passed after that |
| 10:17–10:23 | Restarted three more times, storage once, 79 MiB free at the lowest; swap of the laptop grew to 10 GB and its disk fell to 2.8 GB |
| 10:24:29 | Stopped our whole stack cleanly: 13 GB of disk free again |

`docker_vm_memory_available_bytes`: lowest value in ten minutes 105 MiB. `docker inspect` says `oom=false` for both containers. The likely reason is the kernel's OOM killer choosing the largest process of the whole VM: the driver log ends with `ConnectionRefusedError`, which is what Python sees when its JVM is gone. The kernel log was not read, so this is not proven.

## Were data lost or duplicated?

```
$ make drill-proof FROM=2026-12-23T07:59 TO=2026-12-23T08:09
drill-proof 2026-12-23 07:59 .. 08:09 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 39,353 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 205,246 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 39,783 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 39,783 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 147 symbol-minutes, 39,783 trades
OK   ClickHouse md.trades FINAL = silver: 147 symbol-minutes, 39,783 trades
6/6 checks passed
```

This range covers the first two restarts. The third one:

```
$ make drill-proof FROM=2026-12-23T08:09 TO=2026-12-23T08:16
drill-proof 2026-12-23 08:09 .. 08:16 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 28,216 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 128,944 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 27,806 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 27,806 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 103 symbol-minutes, 27,806 trades
OK   ClickHouse md.trades FINAL = silver: 103 symbol-minutes, 27,806 trades
6/6 checks passed
```

The restarts at 09:40 and 10:17–10:23, checked after the backlog was read:

```
$ make drill-proof FROM=2026-12-23T09:37 TO=2026-12-23T10:41
drill-proof 2026-12-23 09:37 .. 10:41 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 192,020 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 921,058 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 191,999 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 191,999 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 685 symbol-minutes, 191,999 trades
OK   ClickHouse md.trades FINAL = silver: 685 symbol-minutes, 191,999 trades
6/6 checks passed
```

The first check selects by Kafka time, the others by trade time, so their totals differ at the edges.

## What these checks missed
The checks above cover trades, not the candles ClickHouse serves. `make verify-serving` failed after the restarts: 15 minutes that were final in Iceberg were still open in ClickHouse. The driver had died between the Iceberg MERGE and the ClickHouse insert, and the retry saw nothing left to close (ADR 0009). The check compared one gold table of four, so it was extended and run over 24 hours:

```
$ make verify-serving ARGS="--hours 24"      # before the repair
verify-serving
OK   md.kafka_errors empty: 0 rows (9 more from drills)
OK   symbols in md.trades (1 h): 15 present
FAIL md.ohlcv_1m FINAL = gold.ohlcv_1m: 15728 gold windows, 15698 served; 30 differences, first: ["missing ('ADAUSDT', 1798018680)", "missing ('ADAUSDT', 1798019280)", "missing ('ATOMUSDT', 1798018680)"]
FAIL md.ohlcv_5m FINAL = gold.ohlcv_5m: 3251 gold windows, 3250 served; 1 differences, first: ["missing ('DOTUSDT', 1798019100)"]
FAIL md.spread_1m FINAL = gold.spread_1m: 12731 gold windows, 12716 served; 15 differences, first: ["missing ('ADAUSDT', 1797940020)", "missing ('ATOMUSDT', 1797940020)", "missing ('AVAXUSDT', 1797940020)"]
FAIL md.anomalies_1m FINAL = gold.anomalies_1m: 12400 gold windows, 12385 served; 15 differences, first: ["missing ('ADAUSDT', 1797939960)", "missing ('ATOMUSDT', 1797939960)", "missing ('AVAXUSDT', 1797939960)"]
OK   trades per minute: ClickHouse (Kafka) = gold (Spark): 12474 minute-symbol pairs, 2,360,419 dump trades left out
3/7 checks passed
```

The spread and anomaly rows are from 2026-12-22 11:46–11:47, minutes before the disk failure of that day.

Repair: the write order was changed, `make reaggregate` rebuilt the candles and spreads of both ranges, and the 15 anomaly rows were copied from Iceberg by a one-off script, because `reaggregate` does not write anomalies.

```
$ make verify-serving ARGS="--hours 24"      # after the repair
verify-serving
OK   md.kafka_errors empty: 0 rows (9 more from drills)
OK   symbols in md.trades (1 h): 15 present
OK   md.ohlcv_1m FINAL = gold.ohlcv_1m: 15727 gold windows, 15727 served
OK   md.ohlcv_5m FINAL = gold.ohlcv_5m: 3251 gold windows, 3251 served
OK   md.spread_1m FINAL = gold.spread_1m: 12731 gold windows, 12731 served
OK   md.anomalies_1m FINAL = gold.anomalies_1m: 12399 gold windows, 12399 served
OK   trades per minute: ClickHouse (Kafka) = gold (Spark): 12473 minute-symbol pairs, 2,360,419 dump trades left out
7/7 checks passed
```

The first attempt at the repair (a second Spark JVM next to the stream) used up the memory once more and the driver died at 11:37, this time with the new write order. The last comparison was made after that crash.

```
$ make drill-proof FROM=2026-12-23T11:30 TO=2026-12-23T11:40
drill-proof 2026-12-23 11:30 .. 11:40 UTC
OK   bronze.trades_raw: Kafka offsets without holes or repeats: 36,604 records in 5 partitions, 0 missing, 0 repeated
OK   bronze.quotes_raw: Kafka offsets without holes or repeats: 180,892 records in 5 partitions, 0 missing, 0 repeated
OK   every bronze trade is in silver: 36,604 trades, 0 not in silver
OK   silver.trades: no duplicate (symbol, trade_id): 36,604 rows, 0 duplicate keys
OK   gold.ohlcv_1m trade_count = silver: 148 symbol-minutes, 36,604 trades
OK   ClickHouse md.trades FINAL = silver: 148 symbol-minutes, 36,604 trades
6/6 checks passed
```

## What changed
`make drill-*` refuses to start when less than 1.6 GiB is free in the VM, and waits for it again before the proof. When the memory runs out, the runbook says to stop our own driver cleanly first (`docs/runbooks/host_resources.md`).
