"""What the streaming checkpoints say about each query, and repair after a crash.

Spark keeps `offsets/<n>` (planned) and `commits/<n>` (finished) per micro-batch. Two things
outside Spark depend on them:

- Snapshot expiry must keep the Iceberg snapshot a stopped query will resume from. Losing it
  is fatal for the query ("Cannot load current offset at snapshot ...").
- When the VM's disk fails or loses power, the newest offset and commit files can survive with
  0 bytes (Spark renames them into place without fsync; seen twice on 2026-12-22). Spark then
  refuses to start.
"""

from __future__ import annotations

import json
from collections.abc import Callable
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


# Kafka end offsets (partition → next offset) after the given ones, as found in a bronze table.
TableEnds = Callable[[dict[str, int]], dict[str, int]]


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


def repair_torn_batch(
    checkpoint_dir: str, query: str, table_ends: TableEnds | None = None
) -> str | None:
    """Repair a newest batch whose offset or commit file has 0 bytes; None if nothing is torn.

    Silver and gold sinks are idempotent MERGEs: the torn files are set aside and Spark plans
    the batch again ("replanned"). The bronze sink appends, so for it `table_ends` asks the
    table itself. If rows past the previous batch's offsets are there, the batch was written
    (an Iceberg commit is all or nothing): its end offsets are read back from the table and it
    is marked finished ("restored"). Running it again could store the same records twice."""
    offsets = Path(checkpoint_dir) / query / "offsets"
    commits = offsets.parent / "commits"
    ids = batch_ids(offsets)
    if not ids:
        return None
    batch = ids[-1]
    torn = [
        d for d in (offsets, commits) if (d / str(batch)).is_file() and not _size(d / str(batch))
    ]
    if not torn:
        return None

    previous = offsets / str(batch - 1)
    lines = previous.read_text(encoding="utf-8").splitlines() if previous.is_file() else []
    ends: dict[str, int] = {}
    topic = ""
    if table_ends is not None:
        if not lines:
            raise TornCheckpointError(f"{query}: batch {batch} is torn and {batch - 1} is missing")
        ((topic, before),) = json.loads(lines[-1]).items()
        ends = {**before, **table_ends(before)}
        if ends == before:
            ends = {}

    for directory in torn:
        # Renamed, not deleted: the evidence stays. Spark ignores names that are not numbers.
        (directory / str(batch)).rename(directory / f".torn-{batch}")
        (directory / f".{batch}.crc").unlink(missing_ok=True)
    if not ends:
        # Without its commit the batch is open again, so the commit must go with the offsets.
        if offsets in torn and (commits / str(batch)).is_file():
            (commits / str(batch)).rename(commits / f".torn-{batch}")
            (commits / f".{batch}.crc").unlink(missing_ok=True)
        log.warning("torn_batch_replanned", query=query, batch_id=batch)
        return "replanned"

    if offsets in torn:
        position = json.dumps({topic: ends}, separators=(",", ":"))
        (offsets / str(batch)).write_text("\n".join([*lines[:-1], position]), encoding="utf-8")
    if not (commits / str(batch)).is_file():
        done = (commits / str(batch - 1)).read_text(encoding="utf-8")
        (commits / str(batch)).write_text(done, encoding="utf-8")
    log.warning("torn_batch_restored", query=query, batch_id=batch, ends=ends)
    return "restored"


def _size(path: Path) -> int:
    return path.stat().st_size
