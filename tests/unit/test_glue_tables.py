"""AWS and the laptop must have the same tables (infra/terraform, sql/iceberg_ddl)."""

from __future__ import annotations

from scripts.glue_tables import TARGET, render, tables

from csl.streaming.ddl import statements


def test_terraform_tables_are_up_to_date() -> None:
    assert TARGET.read_text() == render(), "run `make glue-tables`"


def test_every_table_is_translated() -> None:
    created = [s for s in statements() if s.startswith("CREATE TABLE")]
    assert len(tables()) == len(created)
    trades = tables()["silver.trades"]
    assert trades["sort"] == ["symbol", "trade_id"]
    assert trades["partitions"] == [
        {"source": "trade_time", "transform": "day", "name": "trade_time_day"}
    ]
    types = {c["name"]: (c["type"], c["required"]) for c in trades["columns"]}
    assert types["price"] == ("decimal(28,8)", True)
    assert types["event_time"] == ("timestamptz", False)
