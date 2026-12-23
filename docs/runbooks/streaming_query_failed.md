# A streaming query failed

**Impact.** Bronze, silver and gold stop. Nothing is lost while Kafka still has the data: about 4 hours for the busiest partition (ADR 0005). ClickHouse reads Kafka on its own, so raw trades and quotes stay live; candles stop.

## Symptoms
- `StreamingQueryDown`: no progress for 120 s, or the driver is not reachable.
- Pipeline Health: "Micro-batch duration", "Gold watermark behind now".

One failed query stops the whole driver on purpose. Docker starts it again and every query continues after its last committed batch.

## Diagnosis
```bash
docker inspect -f 'restarts={{.RestartCount}} exit={{.State.ExitCode}} started={{.State.StartedAt}}' csl-spark-streaming-1
```
```bash
docker logs csl-spark-streaming-1 --since 30m 2>&1 | grep -E 'query_failed|torn_batch|TornCheckpoint|ConnectionRefused|queries_started' | tail
```

| What you see | Cause and fix |
|---|---|
| Restarted once, now running | Nothing to do. Verify below |
| Log ends with `ConnectionRefusedError` | The JVM vanished, usually killed for lack of memory: [host_resources](host_resources.md) |
| S3, Lakekeeper or Kafka errors, restarting in a loop | A dependency is down. Fix that; the driver recovers by itself |
| `torn_batch_replanned`, `torn_batch_restored` | A torn checkpoint file after a power loss was repaired on start (ADR 0011) |
| `TornCheckpointError` | Automatic repair would lose or repeat data. Read "Checkpoints" below |
| `Cannot load current offset at snapshot` | The Iceberg snapshot the query resumes from is gone. Same |

## Checkpoints: never delete them to "make it start"
A checkpoint is the only record of what was already read. Deleting one does this:

| Query | Without its checkpoint |
|---|---|
| `bronze_*` | Reads Kafka from the oldest offset and **appends everything again**. Bronze then has duplicates |
| `silver_*` | Reads all of bronze again. Correct, because of MERGE, but hours of work |
| `gold_*` | Recomputes all windows. Correct, but slow |

So a bronze checkpoint is never deleted. For silver and gold it is the last resort, with the driver stopped, by **renaming** the directory.

## Restart from a chosen point
Do not edit offsets in a checkpoint. Read the range again next to the stream; the MERGE drops what is already there:
```bash
make replay FROM=2026-12-23T08:00 TO=2026-12-23T08:10
```

It refuses a range that the stream has not passed yet. When Kafka no longer has the range, use [backfill](backfill.md).

## Verification
```bash
make drill-proof FROM=2026-12-23T07:59 TO=2026-12-23T08:09
```
```bash
make verify-serving
```
