import json
from datetime import date, datetime
from decimal import Decimal

from tests.spark.conftest import Messages, make_trade
from tradeguard.streaming.transforms import parse_messages, rejected_messages, unique_trades


def changed(**changes: object) -> bytes:
    return json.dumps(json.loads(make_trade(1).to_json()) | changes).encode()


BAD_MESSAGES: list[tuple[bytes | None, str]] = [
    (None, "invalid_json"),
    (b"", "invalid_json"),
    (b"{", "invalid_json"),
    (b"not json", "invalid_json"),
    (b"{}", "missing_field"),
    (changed(agg_id=None), "missing_field"),
    (changed(agg_id="abc"), "missing_field"),
    (changed(agg_id=1.5), "missing_field"),
    (changed(is_buyer_maker="maybe"), "missing_field"),
    (changed(price=None), "missing_field"),
    (changed(schema_version=2), "unsupported_version"),
    (changed(price="0"), "invalid_price"),
    (changed(price="-1"), "invalid_price"),
    (changed(price="abc"), "invalid_price"),
    (changed(price="NaN"), "invalid_price"),
    (changed(price="1.000000001"), "invalid_price"),
    (changed(price="1000000000000"), "invalid_price"),
    (changed(quantity="0.00000000"), "invalid_quantity"),
    (changed(first_trade_id=2), "invalid_id_range"),
    (changed(trade_time_ms=1798743734700 + 300_001), "invalid_time"),
    (changed(trade_time_ms=0), "invalid_time"),
    # Values this large must be rejected, not crash the batch on every retry.
    (changed(trade_time_ms=2**63 - 1, received_at_us=2**63 - 1), "invalid_time"),
    (changed(trade_time_ms=-(2**63)), "invalid_time"),
]


def test_each_bad_message_gets_its_reason(messages: Messages) -> None:
    rows = parse_messages(messages(*[value for value, _ in BAD_MESSAGES])).collect()
    found = [(row.value and bytes(row.value), row.reason) for row in rows]
    assert found == BAD_MESSAGES


def test_rejected_message_is_kept_unchanged(messages: Messages) -> None:
    (row,) = rejected_messages(parse_messages(messages(make_trade(1), b"oops"))).collect()
    assert (bytes(row.key), bytes(row.value)) == (b"k", b"oops")
    headers = {h.key: bytes(h.value) for h in row.headers}
    assert headers == {"reason": b"invalid_json", "stage": b"stream"}


def test_producer_message_becomes_an_exact_ledger_row(messages: Messages) -> None:
    (row,) = unique_trades(parse_messages(messages(make_trade(7))), "run", 3).collect()
    assert row.asDict() == {
        "trade_date": date(2026, 12, 31),
        "symbol": "BTCUSDT",
        "agg_id": 7,
        "price": Decimal("49179.93000000"),
        "quantity": Decimal("0.00014000"),
        "first_trade_id": 7,
        "last_trade_id": 7,
        "trade_time": datetime(2026, 12, 31, 19, 2, 14, 628000),
        "is_buyer_maker": False,
        "source": "live",
        "received_at": datetime(2026, 12, 31, 19, 2, 14, 700123),
        "run_id": "run",
        "batch_id": 3,
    }


def test_trade_date_follows_utc_days(messages: Messages) -> None:
    midnight = 1798761600000  # 2027-01-01 00:00 UTC, 05:30 in India
    received = (midnight + 1000) * 1000
    times = [midnight - 1, midnight]
    trades = [
        make_trade(i, trade_time_ms=t, received_at_us=received) for i, t in enumerate(times, 1)
    ]
    rows = unique_trades(parse_messages(messages(*trades)), "run", 0).orderBy("agg_id").collect()
    assert [row.trade_date for row in rows] == [date(2026, 12, 31), date(2027, 1, 1)]


def test_repeats_in_a_batch_keep_the_first_received(messages: Messages) -> None:
    late = make_trade(1, source="repair", received_at_us=1798743739000000)
    other_symbol = make_trade(1, symbol="ETHUSDT")
    rows = unique_trades(
        parse_messages(messages(late, make_trade(1), other_symbol)), "run", 0
    ).collect()
    assert sorted((r.symbol, r.source) for r in rows) == [("BTCUSDT", "live"), ("ETHUSDT", "live")]
