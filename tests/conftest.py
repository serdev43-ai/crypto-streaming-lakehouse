from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
WS_SAMPLE = FIXTURES / "ws_sample.jsonl"


class ListSink:
    """In-memory RecordSink: records what the router would send to Kafka."""

    def __init__(self, fail_buffer_times: int = 0, fail_on: set[str] | None = None) -> None:
        self.sent: list[tuple[str, str | None, dict[str, Any]]] = []
        self.polls = 0
        self._fail_buffer_times = fail_buffer_times
        self._fail_on = fail_on or set()

    def send(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        if topic in self._fail_on:
            raise ValueError(f"cannot serialise for {topic}")
        if self._fail_buffer_times > 0:
            self._fail_buffer_times -= 1
            raise BufferError("Local: Queue full")
        self.sent.append((topic, key, value))

    def poll(self, timeout: float) -> int:
        self.polls += 1
        return 0

    def flush(self, timeout: float) -> int:
        return 0

    def on(self, topic: str) -> list[dict[str, Any]]:
        return [v for t, _, v in self.sent if t == topic]


@pytest.fixture
def ws_lines() -> list[str]:
    return WS_SAMPLE.read_text(encoding="utf-8").splitlines()


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("RUN_LIVE") == "1":
        return
    skip_live = pytest.mark.skip(reason="live test: set RUN_LIVE=1")
    for item in items:
        if "live" in item.keywords:
            item.add_marker(skip_live)
