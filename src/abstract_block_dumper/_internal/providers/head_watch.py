"""Telling which endpoints of a pool are behind the chain, from the chain heads they answer."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from abstract_block_dumper._internal.providers.endpoint_pool import Endpoint

MAX_HEAD_LAG_BLOCKS: Final = 2
"""How many blocks an endpoint's head may be below another endpoint's before the endpoint counts as behind."""

HEAD_STALL_SECONDS: Final = 36.0
"""How long an endpoint's head may stay at one block before the other endpoints are asked: three 12 s blocks."""

HEAD_COMPARE_INTERVAL_SECONDS: Final = 30.0
"""The shortest time between two comparisons of one head across the endpoints of a pool."""


@dataclass
class _Seen:
    head: int
    risen_at: float


class HeadWatch:
    """
    What the reads of one chain head, such as the finalized one, have shown about the endpoints of a pool.

    An endpoint is behind when another endpoint of its pool answers, in the same comparison, a
    head more than `max_lag_blocks` above its own. The other endpoints are asked only when the
    endpoint that answered a read gives a reason itself: its head has not risen for
    `stall_seconds`, or is more than `max_lag_blocks` below a head already returned to the
    caller. So an endpoint that keeps up with the chain is never judged by what a backup
    answers, and a chain that has stopped, where every endpoint answers the same head, puts no
    endpoint behind. Comparisons are at least `compare_interval` seconds apart, so a reason that
    lasts, such as a stopped chain, costs each other endpoint one head read per interval.

    The watch only keeps what was read and decides: `SubstrateReader.read_head` runs the reads
    and fails the endpoints a comparison puts behind. A watch belongs to one head of one pool;
    the latest and the finalized head are different heads and need a watch each. Times are the
    caller's monotonic clock. Not thread-safe: a reader calls it under its own lock.
    """

    def __init__(
        self,
        *,
        max_lag_blocks: int = MAX_HEAD_LAG_BLOCKS,
        stall_seconds: float = HEAD_STALL_SECONDS,
        compare_interval: float = HEAD_COMPARE_INTERVAL_SECONDS,
    ) -> None:
        if max_lag_blocks < 0:
            msg = "max_lag_blocks must not be negative"
            raise ValueError(msg)
        self.max_lag_blocks = max_lag_blocks
        self.stall_seconds = stall_seconds
        self.compare_interval = compare_interval
        self._seen: dict[Endpoint, _Seen] = {}
        self._highest_returned: int | None = None
        self._compared_at = -math.inf

    def observe(self, endpoint: Endpoint, head: int, now: float) -> bool:
        """
        Record the head `endpoint` answered at `now` and return whether to compare it with the other endpoints'.

        A comparison is due when the endpoint's head has not risen for `stall_seconds` or is more
        than `max_lag_blocks` below the highest head returned so far, and the last comparison is
        at least `compare_interval` old.
        """
        risen_at = self._record(endpoint, head, now)
        stalled = now - risen_at >= self.stall_seconds
        lagging = self._highest_returned is not None and head < self._highest_returned - self.max_lag_blocks
        return (stalled or lagging) and now - self._compared_at >= self.compare_interval

    def compare(self, heads: Mapping[Endpoint, int], now: float) -> list[Endpoint]:
        """
        Record the heads endpoints answered in one comparison at `now` and return those that are behind.

        An endpoint is behind when its head is more than `max_lag_blocks` below the highest of
        `heads`. The endpoints come back in the order of `heads`.
        """
        self._compared_at = now
        for endpoint, head in heads.items():
            self._record(endpoint, head, now)
        highest = max(heads.values())
        return [endpoint for endpoint, head in heads.items() if head < highest - self.max_lag_blocks]

    def returned(self, head: int) -> None:
        """Record a head a read returned to its caller."""
        if self._highest_returned is None or head > self._highest_returned:
            self._highest_returned = head

    def _record(self, endpoint: Endpoint, head: int, now: float) -> float:
        """Keep the highest head `endpoint` answered and return when it reached it."""
        seen = self._seen.get(endpoint)
        if seen is None or head > seen.head:
            self._seen[endpoint] = _Seen(head, now)
            return now
        return seen.risen_at
