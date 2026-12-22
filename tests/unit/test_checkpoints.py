from __future__ import annotations

from pathlib import Path

import pytest

from csl.streaming.checkpoints import (
    TornCheckpointError,
    repair_torn_batch,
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


@pytest.mark.parametrize("commits", [[10], [10, 11]])
def test_an_idempotent_query_plans_a_torn_batch_again(tmp_path: Path, commits: list[int]) -> None:
    q = _query(tmp_path, {10: _offset(100), 11: ""}, commits)
    assert repair_torn_batch(str(tmp_path), "silver_trades") == "replanned"
    assert not (q / "offsets" / "11").exists()
    assert not (q / "offsets" / ".11.crc").exists()
    assert (q / "offsets" / ".torn-11").exists()
    assert not (q / "commits" / "11").exists(), "a finished batch would not run again"
    assert repair_torn_batch(str(tmp_path), "silver_trades") is None, "nothing left to repair"


def test_a_torn_commit_alone_keeps_the_planned_offsets(tmp_path: Path) -> None:
    q = _query(tmp_path, {10: _offset(100), 11: _offset(110)}, [10, 11])
    (q / "commits" / "11").write_text("")
    assert repair_torn_batch(str(tmp_path), "silver_trades") == "replanned"
    assert (q / "offsets" / "11").read_text() == _offset(110)
    assert not (q / "commits" / "11").exists()


KAFKA = 'v1\n{"batchWatermarkMs":0}\n{"md.trades.v1":{"0":500,"1":0,"2":70}}'


def test_a_bronze_batch_found_in_the_table_is_restored_from_it(tmp_path: Path) -> None:
    q = _query(tmp_path, {10: KAFKA, 11: ""}, [10, 11])
    (q / "commits" / "11").write_text("")
    asked: list[dict[str, int]] = []

    def table_ends(before: dict[str, int]) -> dict[str, int]:
        asked.append(before)
        return {"0": 520}  # partition 2 got nothing in this batch

    assert repair_torn_batch(str(tmp_path), "silver_trades", table_ends) == "restored"
    assert asked == [{"0": 500, "1": 0, "2": 70}]
    assert (q / "offsets" / "11").read_text() == KAFKA.replace('"0":500', '"0":520')
    assert (q / "commits" / "11").read_text() == (q / "commits" / "10").read_text()


def test_a_bronze_batch_missing_from_the_table_is_planned_again(tmp_path: Path) -> None:
    q = _query(tmp_path, {10: KAFKA, 11: ""}, [10])
    assert repair_torn_batch(str(tmp_path), "silver_trades", lambda _: {}) == "replanned"
    assert not (q / "offsets" / "11").exists()


def test_repair_refuses_bronze_without_the_previous_offsets(tmp_path: Path) -> None:
    q = _query(tmp_path, {11: ""}, [11])
    with pytest.raises(TornCheckpointError, match="10 is missing"):
        repair_torn_batch(str(tmp_path), "silver_trades", lambda _: {})
    assert (q / "offsets" / "11").exists(), "a refused repair changes nothing"
