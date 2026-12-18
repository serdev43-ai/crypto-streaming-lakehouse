"""Typed models of the Binance combined-stream messages we consume.

Field names follow the real payloads recorded in `tests/fixtures/ws_sample.jsonl`
(see docs/data_sources.md). Binance sends prices and quantities as strings; we keep them as
`Decimal` from the first parse so no float rounding ever enters the pipeline, and we refuse a
JSON float outright instead of silently converting it.
"""

from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field


def _decimal_from_str(value: Any) -> Decimal:
    """Only strings (or Decimals) are accepted: a float here means the payload changed shape."""
    if isinstance(value, Decimal):
        return value
    if not isinstance(value, str):
        raise ValueError(f"expected a decimal string, got {type(value).__name__}")
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"not a decimal: {value!r}") from exc
    if not result.is_finite():
        raise ValueError(f"not a finite decimal: {value!r}")
    return result


DecimalStr = Annotated[Decimal, BeforeValidator(_decimal_from_str)]
PositiveDecimal = Annotated[DecimalStr, Field(gt=0)]
NonNegativeDecimal = Annotated[DecimalStr, Field(ge=0)]


class _Event(BaseModel):
    # populate_by_name lets tests build models with readable names; JSON uses Binance's letters.
    model_config = ConfigDict(frozen=True, populate_by_name=True, extra="ignore")


class TradeEvent(_Event):
    """`<symbol>@trade`: one executed trade. Times are epoch milliseconds."""

    event_type: Literal["trade"] = Field(alias="e")
    event_time_ms: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", min_length=1)
    trade_id: int = Field(alias="t", ge=0)
    price: PositiveDecimal = Field(alias="p")
    qty: PositiveDecimal = Field(alias="q")
    trade_time_ms: int = Field(alias="T", gt=0)
    buyer_is_maker: bool = Field(alias="m")
    # "M" is documented by Binance as "ignore"; it is kept only so the fixture round-trips.
    ignore_flag: bool | None = Field(default=None, alias="M")


class BookTicker(_Event):
    """`<symbol>@bookTicker`: best bid/ask. Spot payloads carry NO event time field."""

    update_id: int = Field(alias="u", ge=0)
    symbol: str = Field(alias="s", min_length=1)
    bid_px: NonNegativeDecimal = Field(alias="b")
    bid_qty: NonNegativeDecimal = Field(alias="B")
    ask_px: NonNegativeDecimal = Field(alias="a")
    ask_qty: NonNegativeDecimal = Field(alias="A")


class StreamFrame(BaseModel):
    """Combined-stream wrapper: `{"stream": "btcusdt@trade", "data": {...}}`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    stream: str
    data: dict[str, Any]

    @property
    def kind(self) -> str:
        """Stream type after the `@`, e.g. `trade` or `bookTicker`."""
        return self.stream.partition("@")[2]


MarketEvent = TradeEvent | BookTicker


def parse_frame(text: str | bytes) -> tuple[StreamFrame, MarketEvent]:
    """Parse one WebSocket text frame.

    Raises `ValueError` (pydantic's ValidationError is a subclass) for anything we cannot
    type: the caller routes those to the DLQ instead of crashing the read loop.
    """
    # Plain json.loads on purpose: a JSON number for a price stays a float and is rejected by
    # DecimalStr, which is how we notice the payload format changed.
    raw = json.loads(text)
    frame = StreamFrame.model_validate(raw)
    match frame.kind:
        case "trade":
            event: MarketEvent = TradeEvent.model_validate(frame.data)
        case "bookTicker":
            event = BookTicker.model_validate(frame.data)
        case other:
            raise ValueError(f"unsupported stream type {other!r} in {frame.stream!r}")
    if event.symbol.lower() != frame.stream.partition("@")[0]:
        raise ValueError(f"symbol {event.symbol!r} does not match stream {frame.stream!r}")
    return frame, event
