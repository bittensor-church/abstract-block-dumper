"""Telling which endpoints of a pool are behind the chain, from the chain heads they answer."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from abstract_block_dumper._internal.numeric import (
    is_non_negative_integer,
    is_non_negative_number,
    is_positive_number,
)
from abstract_block_dumper._internal.providers.endpoint_pool import (
    FIRST_COOLDOWN_SECONDS,
    MAX_COOLDOWN_DOUBLINGS,
    MAX_COOLDOWN_SECONDS,
    Endpoint,
)

MAX_HEAD_LAG_BLOCKS: Final = 10
"""How many blocks an endpoint's head may be below another endpoint's before the endpoint counts as behind."""

HEAD_STALL_SECONDS: Final = 36.0
"""How long an endpoint's head may stay at one block before the other endpoints are asked: three 12 s blocks."""

HEAD_COMPARE_INTERVAL_SECONDS: Final = 30.0
"""The shortest time between two comparisons of one head across the endpoints of a pool."""


@dataclass
class _Seen:
    head: int
    risen_at: float


@dataclass
class _Lag:
    behind_in_a_row: int = 0
    cooldown_until: float = -math.inf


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

    Lag cooldowns live here, separate from transport health in `EndpointPool`: an endpoint
    behind on the latest head does not automatically get skipped for unrelated reads, and
    `SubstrateReader.read_head` passes `cooldowns()` as `extra_cooldowns` to the pool. Each
    comparison that puts an endpoint behind doubles its lag cooldown from `first_cooldown` up
    to `max_cooldown`; a comparison where it keeps up clears its lag state. A watch belongs to
    one head of one pool; the latest and the finalized head need a watch each. Times are the
    caller's monotonic clock. Not thread-safe: a reader calls it under its own lock.
    """

    def __init__(
        self,
        *,
        max_lag_blocks: int = MAX_HEAD_LAG_BLOCKS,
        stall_seconds: float = HEAD_STALL_SECONDS,
        compare_interval: float = HEAD_COMPARE_INTERVAL_SECONDS,
        first_cooldown: float = FIRST_COOLDOWN_SECONDS,
        max_cooldown: float = MAX_COOLDOWN_SECONDS,
    ) -> None:
        if not is_non_negative_integer(max_lag_blocks):
            msg = "max_lag_blocks must be a non-negative integer"
            raise ValueError(msg)
        if not is_positive_number(stall_seconds) or not math.isfinite(stall_seconds):
            msg = "stall_seconds must be a finite positive number"
            raise ValueError(msg)
        if not is_non_negative_number(compare_interval) or not math.isfinite(compare_interval):
            msg = "compare_interval must be a finite non-negative number"
            raise ValueError(msg)
        if not is_positive_number(first_cooldown) or not math.isfinite(first_cooldown):
            msg = "first_cooldown must be a finite positive number"
            raise ValueError(msg)
        if not is_positive_number(max_cooldown) or not math.isfinite(max_cooldown) or max_cooldown < first_cooldown:
            msg = "max_cooldown must be a finite number >= first_cooldown"
            raise ValueError(msg)
        self._max_lag_blocks = max_lag_blocks
        self._stall_seconds = stall_seconds
        self._compare_interval = compare_interval
        self._first_cooldown = first_cooldown
        self._max_cooldown = max_cooldown
        self._seen: dict[Endpoint, _Seen] = {}
        self._lag: dict[Endpoint, _Lag] = {}
        self._suspect: set[Endpoint] = set()
        self._highest_returned: int | None = None
        self._compared_at = -math.inf

    @property
    def max_lag_blocks(self) -> int:
        return self._max_lag_blocks

    @property
    def stall_seconds(self) -> float:
        return self._stall_seconds

    @property
    def compare_interval(self) -> float:
        return self._compare_interval

    @property
    def first_cooldown(self) -> float:
        return self._first_cooldown

    @property
    def max_cooldown(self) -> float:
        return self._max_cooldown

    def cooldowns(self) -> dict[Endpoint, float]:
        """Lag cooldown deadlines for endpoints currently marked behind."""
        return {endpoint: lag.cooldown_until for endpoint, lag in self._lag.items()}

    def lag_state(self, endpoint: Endpoint) -> tuple[int, float]:
        """Return `(behind_in_a_row, cooldown_until)` for `endpoint`, or `(0, -inf)` if not lagging."""
        lag = self._lag.get(endpoint)
        if lag is None:
            return (0, -math.inf)
        return (lag.behind_in_a_row, lag.cooldown_until)

    def is_suspect(self, endpoint: Endpoint) -> bool:
        """Return whether `endpoint` is currently stalled, lagging, or marked behind."""
        return endpoint in self._suspect

    def reset(self) -> None:
        """Forget all observed heads, lag state, suspects, and comparison history."""
        self._seen.clear()
        self._lag.clear()
        self._suspect.clear()
        self._highest_returned = None
        self._compared_at = -math.inf

    def observe(self, endpoint: Endpoint, head: int, now: float) -> bool:
        """
        Record the head `endpoint` answered at `now` and return whether to compare it with the other endpoints'.

        A comparison is due when the endpoint's head has not risen for `stall_seconds` or is more
        than `max_lag_blocks` below the highest head returned so far, and the last comparison is
        at least `compare_interval` old. When the endpoint is neither stalled nor lagging, its
        lag state is cleared.
        """
        if not is_non_negative_integer(head):
            msg = "head must be a non-negative integer"
            raise ValueError(msg)
        risen_at = self._record(endpoint, head, now)
        stalled = now - risen_at >= self._stall_seconds
        lagging = self._highest_returned is not None and head < self._highest_returned - self._max_lag_blocks
        suspect = stalled or lagging
        if not suspect:
            self._lag.pop(endpoint, None)
            self._suspect.discard(endpoint)
            return False
        self._suspect.add(endpoint)
        return now - self._compared_at >= self._compare_interval

    def compare(
        self,
        heads: Mapping[Endpoint, int],
        now: float,
        *,
        prior_failures: Mapping[Endpoint, int] | None = None,
        complete: bool = False,
    ) -> list[Endpoint]:
        """
        Record the heads endpoints answered in one comparison at `now` and return those that are behind.

        An endpoint is behind when its head is more than `max_lag_blocks` below the highest of
        `heads`. The endpoints come back in the order of `heads`. A single-endpoint `heads`
        mapping records the head without updating `_compared_at` or clearing lag state. When
        `complete` is true (every endpoint of the pool answered), a lower highest head lowers
        the stored high-water marks so a chain rollback or re-seed can recover.
        """
        if not heads:
            msg = "heads must not be empty"
            raise ValueError(msg)
        for head in heads.values():
            if not is_non_negative_integer(head):
                msg = "head must be a non-negative integer"
                raise ValueError(msg)
        if len(heads) < 2:
            for endpoint, head in heads.items():
                self._record(endpoint, head, now)
            return []
        self._compared_at = now
        highest = max(heads.values())
        if complete:
            if self._highest_returned is not None and highest < self._highest_returned:
                self._highest_returned = highest
            for endpoint, head in heads.items():
                if endpoint in self._seen and head < self._seen[endpoint].head:
                    self._seen[endpoint] = _Seen(head, now)
        for endpoint, head in heads.items():
            self._record(endpoint, head, now)
        behind = [endpoint for endpoint, head in heads.items() if head < highest - self._max_lag_blocks]
        behind_set = set(behind)
        for endpoint in heads:
            if endpoint in behind_set:
                lag = self._lag.setdefault(endpoint, _Lag())
                prior = (prior_failures or {}).get(endpoint, 0)
                lag.behind_in_a_row = max(lag.behind_in_a_row, prior) + 1
                doublings = min(lag.behind_in_a_row - 1, MAX_COOLDOWN_DOUBLINGS)
                cooldown = min(self._first_cooldown * 2**doublings, self._max_cooldown)
                lag.cooldown_until = now + cooldown
                self._suspect.add(endpoint)
            else:
                self._lag.pop(endpoint, None)
                self._suspect.discard(endpoint)
        return behind

    def returned(self, head: int) -> None:
        """Record a head a read returned to its caller."""
        if not is_non_negative_integer(head):
            msg = "head must be a non-negative integer"
            raise ValueError(msg)
        if self._highest_returned is None or head > self._highest_returned:
            self._highest_returned = head

    def _record(self, endpoint: Endpoint, head: int, now: float) -> float:
        """Keep the highest head `endpoint` answered and return when it reached it."""
        seen = self._seen.get(endpoint)
        if seen is None or head > seen.head:
            self._seen[endpoint] = _Seen(head, now)
            return now
        return seen.risen_at
