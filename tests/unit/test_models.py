import json
from dataclasses import replace
from typing import Any

import pytest

from tradeguard.models import InvalidTrade, parse_live_event, parse_rest_trade

# A real event from the feasibility capture.
EVENT: dict[str, Any] = {
    "e": "aggTrade",
    "E": 1798743734628,
    "s": "BTCUSDT",
    "a": 4188691907,
    "p": "49179.93000000",
    "q": "0.00014000",
    "f": 7099903199,
    "l": 7099903199,
    "T": 1798743734628,
    "m": False,
    "M": True,
}
RECEIVED_US = 1798743733947000


def test_live_event_becomes_the_documented_message() -> None:
    trade = parse_live_event(json.dumps(EVENT), RECEIVED_US)
    assert trade.key() == b"BTCUSDT:4188691907"
    assert json.loads(trade.to_json()) == {
        "schema_version": 1,
        "symbol": "BTCUSDT",
        "agg_id": 4188691907,
        "price": "49179.93000000",
        "quantity": "0.00014000",
        "first_trade_id": 7099903199,
        "last_trade_id": 7099903199,
        "trade_time_ms": 1798743734628,
        "is_buyer_maker": False,
        "source": "live",
        "received_at_us": RECEIVED_US,
    }


def test_rest_row_differs_from_live_only_in_source() -> None:
    row = {k: v for k, v in EVENT.items() if k not in ("e", "E", "s")}
    live = parse_live_event(json.dumps(EVENT), RECEIVED_US)
    assert parse_rest_trade(row, "BTCUSDT", RECEIVED_US) == replace(live, source="repair")


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"a": None}, "missing_field"),
        ({"a": "4188691907"}, "missing_field"),
        ({"a": True}, "missing_field"),
        ({"m": 0}, "missing_field"),
        ({"p": 49179.93}, "missing_field"),
        ({"p": "0.00000000"}, "invalid_price"),
        ({"p": "-1"}, "invalid_price"),
        ({"p": "NaN"}, "invalid_price"),
        ({"p": "Infinity"}, "invalid_price"),
        ({"p": "abc"}, "invalid_price"),
        ({"p": "1.000000001"}, "invalid_price"),
        ({"p": "1000000000000"}, "invalid_price"),
        ({"p": "1e999999"}, "invalid_price"),
        ({"q": "0"}, "invalid_quantity"),
        ({"f": 7099903200}, "invalid_id_range"),
        ({"T": RECEIVED_US // 1000 + 300_001}, "invalid_time"),
    ],
)
def test_bad_values_are_rejected_with_a_reason(change: dict[str, Any], reason: str) -> None:
    with pytest.raises(InvalidTrade) as caught:
        parse_live_event(json.dumps(EVENT | change), RECEIVED_US)
    assert caught.value.reason == reason


@pytest.mark.parametrize("raw", ["{", "[]", "null", b"\xff\xfe\xfa"])
def test_unreadable_events_are_invalid_json(raw: str | bytes) -> None:
    with pytest.raises(InvalidTrade) as caught:
        parse_live_event(raw, RECEIVED_US)
    assert caught.value.reason == "invalid_json"


def test_boundary_values_are_accepted() -> None:
    limits = {"p": "999999999999.99999999", "q": "0.00000001", "T": RECEIVED_US // 1000 + 300_000}
    assert parse_live_event(json.dumps(EVENT | limits), RECEIVED_US).price == limits["p"]
