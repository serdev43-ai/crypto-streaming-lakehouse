from __future__ import annotations

from pathlib import Path

import pytest

from csl.streaming.checkpoints import (
    TornCheckpointError,
    repair_torn_offsets,
    resume_snapshots,
)


def _offset(snapshot_id: int) -> str:
    # Real file layout: version line, batch metadata, then the source's position.
    return (
        'v1\n{"batchWatermarkMs":0}\n'
        f'{{"version":1,"snapshot_id":{snapshot_id},"position":1,"scan_all_files":false}}'
    )


def _query(root: Path, offsets: dict[int, str], commits: list[int]) -> Path:
    q = root / "silver_trades"
    (q / "offsets").mkdir(parents=True)
    (q / "commits").mkdir()
    for batch, text in offsets.items():
        (q / "offsets" / str(batch)).write_text(text)
        (q / "offsets" / f".{batch}.crc").write_text("")
    for batch in commits:
        (q / "commits" / str(batch)).write_text("v1\n{}")
    return q


def test_both_possible_restart_points_are_protected(tmp_path: Path) -> None:
    _query(tmp_path, {9: _offset(90), 10: _offset(100), 11: _offset(110)}, [9, 10])
    assert resume_snapshots(str(tmp_path), "silver_trades") == {100, 110}


def test_a_new_or_torn_checkpoint_protects_what_is_readable(tmp_path: Path) -> None:
    assert resume_snapshots(str(tmp_path), "silver_trades") == set()
    _query(tmp_path, {10: _offset(100), 11: ""}, [10])
    assert resume_snapshots(str(tmp_path), "silver_trades") == {100}


def test_a_torn_uncommitted_offset_is_set_aside(tmp_path: Path) -> None:
    q = _query(tmp_path, {10: _offset(100), 11: ""}, [10])
    assert repair_torn_offsets(str(tmp_path), "silver_trades", sink_epoch=10)
    assert not (q / "offsets" / "11").exists()
    assert not (q / "offsets" / ".11.crc").exists()
    assert (q / "offsets" / ".torn-11").exists()
    assert not repair_torn_offsets(str(tmp_path), "silver_trades"), "nothing left to repair"


def test_repair_refuses_when_data_could_be_lost(tmp_path: Path) -> None:
    _query(tmp_path, {10: _offset(100), 11: ""}, [10])
    with pytest.raises(TornCheckpointError, match="already in the table"):
        repair_torn_offsets(str(tmp_path), "silver_trades", sink_epoch=11)


def test_repair_refuses_a_committed_batch_without_offsets(tmp_path: Path) -> None:
    _query(tmp_path, {11: ""}, [11])
    with pytest.raises(TornCheckpointError, match="committed"):
        repair_torn_offsets(str(tmp_path), "silver_trades")
