"""What the streaming checkpoints say about each query, and repair after a crash.

Spark keeps `offsets/<n>` (planned) and `commits/<n>` (finished) per micro-batch. Two things
outside Spark depend on them:

- Snapshot expiry must keep the Iceberg snapshot a stopped query will resume from. Losing it
  is fatal for the query ("Cannot load current offset at snapshot ...").
- When the VM's disk fails or loses power, the newest offset file can survive with 0 bytes
  (Spark renames it into place without fsync; seen 2026-12-22). Spark then refuses to start.
"""

from __future__ import annotations

import json
from pathlib import Path

from csl.common.logging import get_logger

log = get_logger(__name__)

# Iceberg table → the query that reads it incrementally.
READERS = {
    "bronze.trades_raw": "silver_trades",
    "bronze.quotes_raw": "silver_quotes",
    "silver.trades": "gold_trades",
    "silver.quotes": "gold_quotes",
}


class TornCheckpointError(RuntimeError):
    """The checkpoint cannot be repaired without losing or repeating data."""


def batch_ids(directory: Path) -> list[int]:
    """Batch numbers in an offsets/ or commits/ directory, oldest first."""
    if not directory.is_dir():
        return []
    return sorted(int(p.name) for p in directory.iterdir() if p.name.isdigit())


def resume_snapshots(checkpoint_dir: str, query: str) -> set[int]:
    """Snapshot ids an Iceberg-reading query may start from.

    The two newest offset files: if the newest batch did not commit, Spark runs it again from
    the end of the one before."""
    offsets = Path(checkpoint_dir) / query / "offsets"
    found: set[int] = set()
    for batch in batch_ids(offsets)[-2:]:
        lines = (offsets / str(batch)).read_text(encoding="utf-8").splitlines()
        if not lines:  # torn file, see repair_torn_offsets
            continue
        try:
            position = json.loads(lines[-1])
        except json.JSONDecodeError:
            continue
        if isinstance(position, dict) and "snapshot_id" in position:
            found.add(int(position["snapshot_id"]))
    return found


def repair_torn_offsets(checkpoint_dir: str, query: str, sink_epoch: int | None = None) -> bool:
    """Set aside a 0-byte newest offset file so that Spark plans that batch again.

    Safe when the batch left no trace. It never committed in Spark (checked here), and the
    silver and gold sinks are idempotent MERGEs. The bronze sink is not: Iceberg skips an epoch
    it already has, so if `sink_epoch` (the last epoch in the bronze table) reached this batch,
    a re-planned batch would be dropped silently. That case stops with an error instead."""
    offsets = Path(checkpoint_dir) / query / "offsets"
    ids = batch_ids(offsets)
    if not ids or (offsets / str(ids[-1])).stat().st_size:
        return False
    batch = ids[-1]
    if batch in batch_ids(offsets.parent / "commits"):
        raise TornCheckpointError(f"{query}: batch {batch} committed but its offsets are empty")
    if sink_epoch is not None and sink_epoch >= batch:
        raise TornCheckpointError(
            f"{query}: batch {batch} is already in the table (epoch {sink_epoch}) but its "
            "offsets are lost; restore them from the table's max kafka_offset per partition"
        )
    # Renamed, not deleted: the evidence stays. Spark ignores names that are not numbers.
    (offsets / str(batch)).rename(offsets / f".torn-{batch}")
    (offsets / f".{batch}.crc").unlink(missing_ok=True)
    log.warning("torn_offset_file_set_aside", query=query, batch_id=batch)
    return True
