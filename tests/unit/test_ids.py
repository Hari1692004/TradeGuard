import random

import pytest

from tradeguard.producer.ids import IdProgress, IdRange, missing_ranges


def confirm(progress: IdProgress, *agg_ids: int) -> int | None:
    for agg_id in agg_ids:
        progress.confirm(agg_id)
    return progress.last_contiguous_id


def test_first_run_has_no_gap() -> None:
    progress = IdProgress(None)
    assert progress.observe(500) is None
    assert progress.last_contiguous_id == 499
    assert confirm(progress, 500) == 500


def test_restart_finds_trades_missed_while_stopped() -> None:
    assert IdProgress(100).observe(106) == IdRange(101, 105)
    assert IdProgress(100).observe(101) is None


def test_a_gap_is_reported_once() -> None:
    progress = IdProgress(100)
    assert progress.observe(104) == IdRange(101, 103)
    assert progress.observe(105) is None
    assert progress.observe(103) is None  # a late arrival is not a new gap


def test_saved_id_never_passes_an_unrepaired_gap() -> None:
    progress = IdProgress(100)
    progress.observe(104)
    assert confirm(progress, 104, 105, 106) == 100
    assert confirm(progress, 101, 103) == 101
    assert confirm(progress, 102) == 106


@pytest.mark.parametrize("seed", range(20))
def test_any_order_with_repeats_matches_a_simple_model(seed: int) -> None:
    rng = random.Random(seed)
    order = [*range(1, 61), *rng.choices(range(1, 61), k=20)]
    rng.shuffle(order)
    progress = IdProgress(0)
    confirmed: set[int] = set()
    for agg_id in order:
        confirmed.add(agg_id)
        expected = next(i for i in range(62) if i + 1 not in confirmed)
        assert confirm(progress, agg_id) == expected


def test_long_gap_keeps_later_confirmations_compact() -> None:
    progress = IdProgress(0)
    confirm(progress, *range(2, 10_000))
    assert progress._ahead == [IdRange(2, 9_999)]


@pytest.mark.parametrize(
    ("present", "expected"),
    [
        ([1, 2, 3, 4, 5], []),
        ([], [(1, 5)]),
        ([2, 4], [(1, 1), (3, 3), (5, 5)]),
        ([1, 5], [(2, 4)]),
    ],
)
def test_missing_ranges(present: list[int], expected: list[tuple[int, int]]) -> None:
    assert missing_ranges(IdRange(1, 5), present) == expected
