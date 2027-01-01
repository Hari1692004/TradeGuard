"""Which trade IDs have been seen, and which are safely in Kafka. No I/O."""

from bisect import bisect_right
from collections.abc import Iterable
from typing import NamedTuple


class IdRange(NamedTuple):
    """Trade IDs from first to last, both included."""

    first: int
    last: int

    @property
    def size(self) -> int:
        return self.last - self.first + 1


def missing_ranges(span: IdRange, present: Iterable[int]) -> list[IdRange]:
    """The parts of `span` not covered by `present`, which must be in ascending order."""
    missing = []
    expected = span.first
    for agg_id in present:
        if agg_id > expected:
            missing.append(IdRange(expected, agg_id - 1))
        expected = agg_id + 1
    if expected <= span.last:
        missing.append(IdRange(expected, span.last))
    return missing


def add_id(ranges: list[IdRange], agg_id: int) -> None:
    """Add one ID to sorted, separate ranges, joining neighbours."""
    at = bisect_right(ranges, agg_id, key=lambda r: r.first)
    if at > 0 and ranges[at - 1].last >= agg_id:
        return
    start, stop, first, last = at, at, agg_id, agg_id
    if at > 0 and ranges[at - 1].last == agg_id - 1:
        start, first = at - 1, ranges[at - 1].first
    if at < len(ranges) and ranges[at].first == agg_id + 1:
        stop, last = at + 1, ranges[at].last
    ranges[start:stop] = [IdRange(first, last)]


class IdProgress:
    """Progress for one symbol.

    `last_contiguous_id` is the highest ID for which every earlier trade is confirmed by
    Kafka. Confirmations beyond a gap wait in `_ahead`, stored as ranges so that a gap
    which stays open for hours does not use more and more memory.
    """

    def __init__(self, last_contiguous_id: int | None) -> None:
        self.last_contiguous_id = last_contiguous_id
        self._highest_seen = last_contiguous_id
        self._ahead: list[IdRange] = []

    def observe(self, agg_id: int) -> IdRange | None:
        """Note a trade from the live feed. Returns the IDs skipped before it, if any."""
        if self._highest_seen is None:
            # The very first run has no history to compare with.
            self.last_contiguous_id = self._highest_seen = agg_id - 1
        expected = self._highest_seen + 1
        self._highest_seen = max(self._highest_seen, agg_id)
        return IdRange(expected, agg_id - 1) if agg_id > expected else None

    def confirm(self, agg_id: int) -> None:
        """Note that Kafka has this trade. Repeats and any order are fine."""
        if self.last_contiguous_id is None or agg_id <= self.last_contiguous_id:
            return
        add_id(self._ahead, agg_id)
        if self._ahead[0].first == self.last_contiguous_id + 1:
            self.last_contiguous_id = self._ahead.pop(0).last
