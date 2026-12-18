from __future__ import annotations

import pytest
from pydantic import ValidationError

from csl.common.config import Settings


def test_defaults_have_fifteen_unique_symbols() -> None:
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert len(settings.symbols) == 15
    assert settings.ws_base_url == "wss://data-stream.binance.vision"


def test_symbols_from_env_are_lowercased(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SYMBOLS", " BTCUSDT, ethusdt ,")
    monkeypatch.setenv("LOG_LEVEL", "debug")
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert settings.symbols == ("btcusdt", "ethusdt")
    assert settings.log_level == "DEBUG"


@pytest.mark.parametrize("value", ["", "btcusdt,BTCUSDT"])
def test_bad_symbols_rejected(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("SYMBOLS", value)
    with pytest.raises(ValidationError):
        Settings(_env_file=None)  # type: ignore[call-arg]
