from __future__ import annotations

import json

import pytest

from csl.common.logging import configure_logging, get_logger


def test_json_logs_carry_correlation_fields(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", json=True)
    get_logger("test").info("gap", symbol="btcusdt", missing_from=10, missing_to=12)
    get_logger("test").debug("hidden")
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "gap"
    assert record["symbol"] == "btcusdt"
    assert record["level"] == "info"
    assert record["logger"] == "test"
