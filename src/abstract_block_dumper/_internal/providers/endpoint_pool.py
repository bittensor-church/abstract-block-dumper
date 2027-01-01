"""Choice of the chain endpoint a read goes to: the main endpoint first, then its backups in order."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from urllib.parse import urlsplit

import structlog

from abstract_block_dumper._internal.services.metrics import increment_endpoint_failures, increment_endpoint_reads

logger = structlog.get_logger(__name__)

FIRST_COOLDOWN_SECONDS: Final = 60.0
"""How long an endpoint is skipped after its first failure in a row."""

MAX_COOLDOWN_SECONDS: Final = 600.0
"""The longest an endpoint is skipped; each further failure in a row doubles the cooldown up to it."""

MAX_COOLDOWN_DOUBLINGS: Final = 32
"""Doublings past which the cooldown stops growing, long after it reaches `max_cooldown`; a float overflows at 1024."""

REFUSAL_WAIT_FALLBACK_SECONDS: Final = 10.0
"""The wait before reconnecting to an endpoint whose refusal named no usable `Retry-After`."""

REFUSAL_WAIT_CEILING_SECONDS: Final = 20.0
"""The longest a reconnect waits for a refusal's `Retry-After`, well inside a 30 s Celery soft time limit."""


class EndpointFailure(StrEnum):
    """Why a chain endpoint failed a read."""

    TIMEOUT = "timeout"
    """The endpoint did not finish the read in time, connecting included."""

    REFUSED = "refused"
    """The endpoint refused this source under its traffic policy, such as HTTP 429 or 403."""

    CONNECTION = "connection"
    """The connection could not be opened, or it broke during the read."""

    ERROR_ANSWER = "error_answer"
    """The endpoint answered with an error a read that a working endpoint always answers, such as a head read."""

    BEHIND = "behind"
    """The endpoint answered a head read with a head behind the one another endpoint of its pool answered."""


@dataclass(frozen=True)
class Endpoint:
    """
    One chain endpoint of a pool.

    `role` names the endpoint by its position, `main` or `backup-N`: logs and metric labels use
    it, or `display_url`, because a full URL may carry an API key in its path or query.
    """

    url: str
    role: str

    @property
    def display_url(self) -> str:
        """The URL without credentials, path or query; a network name such as `finney` as it is."""
        return redacted_url(self.url)


@dataclass
class _Health:
    failures_in_a_row: int = 0
    cooldown_until: float = -math.inf
    connect_not_before: float = -math.inf


class EndpointPool:
    """
    The endpoints of one chain, main first, each skipped for a cooldown after it fails.

    A failure skips the endpoint for `first_cooldown` seconds, doubled with each further failure
    in a row up to `max_cooldown`, and never for less than the `Retry-After` of a refusal. Per-head
    lag cooldowns are kept in `HeadWatch` and passed via `extra_cooldowns` to `attempt_order` and
    `ready_endpoints`, while this pool tracks transport health. A read that succeeds ends the
    endpoint's cooldown and its run of failures. Reads go to the first endpoint out of cooldown,
    so they return to the main endpoint once its cooldown is over, and when every endpoint is in
    cooldown, to the one whose cooldown ends first.

    The pool only chooses: callers open connections, run reads and report every outcome with
    `succeeded` or `failed`. Thread-safe.
    """

    def __init__(
        self,
        name: str,
        urls: Sequence[str],
        *,
        first_cooldown: float = FIRST_COOLDOWN_SECONDS,
        max_cooldown: float = MAX_COOLDOWN_SECONDS,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        """
        Build a pool of `urls`, the first one being the main endpoint and the rest its backups in order.

        `name` tells pools apart in logs and metrics. A URL listed twice keeps its first position.
        """
        unique_urls = list(dict.fromkeys(urls))
        if not unique_urls:
            msg = f"Endpoint pool {name!r} needs at least one endpoint"
            raise ValueError(msg)
        self.name = name
        self.endpoints = tuple(
            Endpoint(url=url, role="main" if position == 0 else f"backup-{position}")
            for position, url in enumerate(unique_urls)
        )
        self._first_cooldown = first_cooldown
        self._max_cooldown = max_cooldown
        self._monotonic = (lambda: time.monotonic()) if monotonic is None else monotonic
        self._lock = threading.Lock()
        self._health = {endpoint: _Health() for endpoint in self.endpoints}
        self._serving: dict[object, Endpoint] = {}

    @property
    def monotonic(self) -> Callable[[], float]:
        return self._monotonic

    @property
    def first_cooldown(self) -> float:
        return self._first_cooldown

    @property
    def max_cooldown(self) -> float:
        return self._max_cooldown

    def attempt_order(self, *, extra_cooldowns: Mapping[Endpoint, float] | None = None) -> list[Endpoint]:
        """
        Endpoints in the order a read tries them.

        Those out of cooldown come first, by position, then the rest by the end of their cooldown.
        `extra_cooldowns` supplies additional per-endpoint cooldown deadlines (for example from a
        `HeadWatch`) that are combined with the pool's own cooldowns via `max`.
        """
        extra = extra_cooldowns or {}
        with self._lock:
            now = self._monotonic()
            deadlines = {
                endpoint: max(self._health[endpoint].cooldown_until, extra.get(endpoint, -math.inf))
                for endpoint in self.endpoints
            }
            ready = [endpoint for endpoint in self.endpoints if deadlines[endpoint] <= now]
            cooling = sorted(
                (endpoint for endpoint in self.endpoints if deadlines[endpoint] > now),
                key=lambda endpoint: deadlines[endpoint],
            )
            return ready + cooling

    def ready_endpoints(self, *, extra_cooldowns: Mapping[Endpoint, float] | None = None) -> list[Endpoint]:
        """Endpoints out of cooldown, by position, honoring any `extra_cooldowns` deadlines."""
        extra = extra_cooldowns or {}
        with self._lock:
            now = self._monotonic()
            return [
                endpoint
                for endpoint in self.endpoints
                if max(self._health[endpoint].cooldown_until, extra.get(endpoint, -math.inf)) <= now
            ]

    def connect_delay(self, endpoint: Endpoint) -> float:
        """Seconds to wait before a new connection to `endpoint` because it refused this source, or 0."""
        with self._lock:
            return max(0.0, self._health[endpoint].connect_not_before - self._monotonic())

    def consecutive_failures(self, endpoint: Endpoint) -> int:
        """Number of transport failures `endpoint` has suffered in a row."""
        with self._lock:
            return self._health[endpoint].failures_in_a_row

    def clear_failures(self, endpoint: Endpoint) -> None:
        """Reset `endpoint`'s transport failure streak and cooldown without counting a served read."""
        with self._lock:
            self._health[endpoint] = _Health()

    def succeeded(self, endpoint: Endpoint, *, stream: object = None) -> None:
        """Record a read `endpoint` finished: it leaves its cooldown and starts a new run of failures."""
        with self._lock:
            self._health[endpoint] = _Health()
            previous = self._serving.get(stream)
            self._serving[stream] = endpoint
        increment_endpoint_reads(self.name, endpoint.role)
        if endpoint == previous or (previous is None and endpoint == self.endpoints[0]):
            return
        log = logger.info if endpoint == self.endpoints[0] else logger.warning
        log(
            "Chain reads moved to another endpoint",
            pool=self.name,
            endpoint=endpoint.role,
            url=endpoint.display_url,
            previous_endpoint=previous.role if previous is not None else None,
        )

    def failed(self, endpoint: Endpoint, failure: EndpointFailure, *, retry_after: str | None = None) -> None:
        """
        Record that `endpoint` failed a read and start its cooldown.

        `retry_after` is the `Retry-After` value of a refusal, in seconds; it lengthens the
        cooldown to at least that long, up to `max_cooldown`, and holds back new connections to
        the endpoint for up to `REFUSAL_WAIT_CEILING_SECONDS`.
        """
        with self._lock:
            now = self._monotonic()
            health = self._health[endpoint]
            health.failures_in_a_row += 1
            doublings = min(health.failures_in_a_row - 1, MAX_COOLDOWN_DOUBLINGS)
            cooldown = min(self._first_cooldown * 2**doublings, self._max_cooldown)
            requested_wait = _requested_wait_seconds(retry_after) if failure is EndpointFailure.REFUSED else None
            if requested_wait is not None:
                cooldown = max(cooldown, min(requested_wait, self._max_cooldown))
                health.connect_not_before = now + min(requested_wait, REFUSAL_WAIT_CEILING_SECONDS)
            health.cooldown_until = now + cooldown
            failures_in_a_row = health.failures_in_a_row
        increment_endpoint_failures(self.name, endpoint.role, failure.value)
        logger.warning(
            "Chain endpoint failed a read; skipping it during its cooldown",
            pool=self.name,
            endpoint=endpoint.role,
            url=endpoint.display_url,
            failure=failure.value,
            failures_in_a_row=failures_in_a_row,
            cooldown_seconds=cooldown,
            retry_after=retry_after,
        )


def redacted_url(url: str) -> str:
    """`url` reduced to its scheme, host and port; a string that is not a URL, such as a network name, as it is."""
    parts = urlsplit(url)
    if not parts.scheme or not parts.hostname:
        return url
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    try:
        port = parts.port
    except ValueError:
        port = None
    return f"{parts.scheme}://{host}" if port is None else f"{parts.scheme}://{host}:{port}"


def _requested_wait_seconds(retry_after: str | None) -> float:
    """
    The delay a `Retry-After` value asks for.

    A missing, negative or non-numeric value, an HTTP date among them, asks for the fallback.
    """
    try:
        seconds = float(retry_after) if retry_after is not None else math.nan
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds) or seconds < 0:
        return REFUSAL_WAIT_FALLBACK_SECONDS
    return seconds
