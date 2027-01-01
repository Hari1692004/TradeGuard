"""The trade message written to Kafka, and the rules a trade must pass."""

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

SCHEMA_VERSION = 1
MAX_FUTURE_MS = 5 * 60 * 1000

# The ledger stores prices and quantities as DECIMAL(20,8).
DECIMAL_PLACES = 8
MAX_DECIMAL = Decimal(10) ** 12

Source = Literal["live", "repair", "replay"]


class InvalidTrade(ValueError):
    """A trade broke a validation rule. `reason` is one of the documented codes."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Trade:
    symbol: str
    agg_id: int
    # Kept as the exchange's text, so no digit changes on the way to the ledger.
    price: str
    quantity: str
    first_trade_id: int
    last_trade_id: int
    trade_time_ms: int
    is_buyer_maker: bool
    source: Source
    received_at_us: int

    def key(self) -> bytes:
        return f"{self.symbol}:{self.agg_id}".encode()

    def to_json(self) -> bytes:
        message = {"schema_version": SCHEMA_VERSION, **asdict(self)}
        return json.dumps(message, separators=(",", ":")).encode()


def parse_live_event(raw: str | bytes, received_at_us: int) -> Trade:
    """Turn one aggTrade event from the WebSocket into a valid Trade."""
    try:
        event = json.loads(raw)
    except ValueError as error:
        raise InvalidTrade("invalid_json", str(error)) from None
    if not isinstance(event, dict):
        raise InvalidTrade("invalid_json", "not a JSON object")
    return _build_trade(event, _field(event, "s", str), "live", received_at_us)


def parse_rest_trade(row: Mapping[str, Any], symbol: str, received_at_us: int) -> Trade:
    """Turn one REST row into a valid Trade. REST rows do not name their symbol."""
    return _build_trade(row, symbol, "repair", received_at_us)


def _build_trade(
    event: Mapping[str, Any], symbol: str, source: Source, received_at_us: int
) -> Trade:
    trade = Trade(
        symbol=symbol,
        agg_id=_field(event, "a", int),
        price=_field(event, "p", str),
        quantity=_field(event, "q", str),
        first_trade_id=_field(event, "f", int),
        last_trade_id=_field(event, "l", int),
        trade_time_ms=_field(event, "T", int),
        is_buyer_maker=_field(event, "m", bool),
        source=source,
        received_at_us=received_at_us,
    )
    _validate(trade)
    return trade


def _field(event: Mapping[str, Any], name: str, kind: type) -> Any:
    value = event.get(name)
    # An exact type check, because Python counts True as an int.
    if type(value) is not kind:
        raise InvalidTrade("missing_field", f"{name} must be {kind.__name__}, got {value!r}")
    return value


def _validate(trade: Trade) -> None:
    _check_decimal("invalid_price", trade.price)
    _check_decimal("invalid_quantity", trade.quantity)
    if trade.first_trade_id > trade.last_trade_id:
        raise InvalidTrade("invalid_id_range", f"{trade.first_trade_id} > {trade.last_trade_id}")
    if trade.trade_time_ms > trade.received_at_us // 1000 + MAX_FUTURE_MS:
        raise InvalidTrade("invalid_time", f"{trade.trade_time_ms} is too far in the future")


def _check_decimal(reason: str, text: str) -> None:
    try:
        value = Decimal(text)
    except InvalidOperation:
        raise InvalidTrade(reason, f"{text!r} is not a number") from None
    if not value.is_finite() or value <= 0:
        raise InvalidTrade(reason, f"{text!r} is not greater than zero")
    if value >= MAX_DECIMAL or value != round(value, DECIMAL_PLACES):
        raise InvalidTrade(reason, f"{text!r} does not fit DECIMAL(20,8)")
