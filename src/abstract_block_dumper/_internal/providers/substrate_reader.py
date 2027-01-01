"""Chain reads with a deadline, each sent to the first endpoint of an `EndpointPool` that answers."""

from __future__ import annotations

import concurrent.futures
import threading
import time
import weakref
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Final, Generic, TypeVar

import bittensor
import structlog
from websockets.exceptions import WebSocketException

from abstract_block_dumper._internal.providers.endpoint_pool import (
    REFUSAL_WAIT_CEILING_SECONDS,
    Endpoint,
    EndpointFailure,
    EndpointPool,
)
from abstract_block_dumper._internal.providers.head_watch import HeadWatch
from abstract_block_dumper._internal.providers.substrate_session import (
    AsyncClient,
    DeadlineExceededError,
    SubstrateSession,
)
from abstract_block_dumper._internal.services.metrics import increment_endpoint_failures

logger = structlog.get_logger(__name__)

IDLE_CLOSE_SECONDS: Final = 300.0
"""How long a connection nobody reads through stays open, such as a backup's after reads return to the main endpoint."""

TIMEOUT_BLAME_SHARE: Final = 0.5
"""
The share of a read's timeout an endpoint must have had for running out of it to fail the endpoint.

An endpoint a read reaches near its deadline, after an earlier endpoint used most of the time,
has not shown that it is slow.
"""

SDK_MISSING_BLOCK_MESSAGES: Final = ("no block at height ", "no header for ", "Block not found for ")
"""How the SDK's `ChainError` begins when the node has no block of that number or hash."""

C = TypeVar("C", bound=AsyncClient)
T = TypeVar("T")


class ChainReadTimeoutError(bittensor.RpcConnectionError, TimeoutError):
    """
    A chain read that did not finish within its deadline.

    It is an `RpcConnectionError`, so code that handles a read the SDK's transport could not
    complete handles a read that ran out of time the same way.
    """


class BlockNotOnEndpointError(bittensor.ChainError):
    """
    A read of a block the endpoint does not have, such as one past its head while it catches up with the chain.

    A read function raises it, for instance when `Client.block_info` returns None, so that
    `SubstrateReader` asks the next endpoint.
    """


class EndpointFaultError(bittensor.ChainError):
    """
    An error answer showing that the endpoint cannot serve reads, such as one to a head read.

    A read function raises it, from the `ChainError` the SDK raised, for a read that a working
    endpoint always answers, so that `SubstrateReader` fails the endpoint and asks the next one.
    """


@dataclass
class _Budget:
    """The time one read has left: its deadline, and the wait for refusals, which is not the read's time."""

    deadline: float
    refusal_wait_left: float = REFUSAL_WAIT_CEILING_SECONDS


def pinned_client(url: str) -> bittensor.Client:
    """
    An SDK client of `url` alone, without fallback or archive endpoints of the SDK's own.

    `url` is a network name or a `ws://` / `wss://` endpoint.
    """
    return bittensor.Client(network=url, fallback_endpoints=[], archive_endpoints=[])


async def client_genesis_hash(client: AsyncClient) -> str | None:
    """Return the chain's genesis hash from `client`, or None when the client exposes no way to read it."""
    if not isinstance(client, bittensor.Client):
        return None
    # The SDK has no public read of a block hash, so a release that renames its private substrate loses the check.
    block_hash = getattr(getattr(client, "_substrate", None), "block_hash", None)
    if block_hash is None:
        logger.warning("Chain identity check skipped: this bittensor SDK gives no way to read the genesis hash")
        return None
    return await block_hash(0)


class SubstrateReader(Generic[C]):
    """
    Runs chain reads through the endpoints of a pool, each read within a deadline counted from its start.

    A read goes to the first endpoint in the pool's order. When that endpoint cannot be connected
    to, refuses this source or drops the connection, it fails and the same read goes on to the
    next endpoint, each endpoint at most once, while the deadline lasts. A read that runs out of
    time raises `ChainReadTimeoutError` and fails the endpoint it was waiting on, unless that
    endpoint had less than `TIMEOUT_BLAME_SHARE` of the timeout. When every endpoint fails, the
    read raises the last endpoint's error.

    An endpoint that answers that it does not have the block, with `BlockNotOnEndpointError` or
    the SDK's `ChainError` for a missing block, does not fail: the same read goes on to the next
    endpoint, and when none has the block, the read raises the last answer. Any other
    `bittensor.ChainError` an endpoint answered with belongs to the read: it fails no endpoint and
    is raised as is. A `ChainError` the SDK raises for a broken connection, such as a reconnect
    rejected with HTTP 503, fails the endpoint, and so does `EndpointFaultError`.

    A chain head read goes through `read_head`, which also skips an endpoint that answers but is
    behind the chain: one whose head stands still, or is below a head already returned, while
    another endpoint of the pool answers a higher one. Lag cooldowns are stored per `HeadWatch`
    and passed to the pool as `extra_cooldowns`. On first use of each connection, `chain_identity`
    (the chain genesis hash by default) is checked so a backup serving another chain fails as
    `EndpointFaultError`, and so does an endpoint that answers the check with an error.

    The reader keeps one connection per endpoint and closes one nobody read through for
    `idle_close_seconds`. Reads run one at a time; the deadline starts once a read's turn comes.
    """

    def __init__(
        self,
        pool: EndpointPool,
        *,
        timeout: float,
        client_factory: Callable[[str], C],
        idle_close_seconds: float = IDLE_CLOSE_SECONDS,
        monotonic: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
        chain_identity: Callable[[C], Awaitable[str | None]] | None = client_genesis_hash,
    ) -> None:
        """Read through `pool`, `timeout` seconds per read, with SDK clients `client_factory` makes from URLs."""
        self.pool = pool
        self.timeout = timeout
        self._client_factory = client_factory
        self._idle_close_seconds = idle_close_seconds
        self._monotonic = pool.monotonic if monotonic is None else monotonic
        self._sleep = (lambda seconds: time.sleep(seconds)) if sleep is None else sleep
        self._chain_identity = chain_identity
        self._lock = threading.Lock()
        self._chain_id_lock = threading.Lock()
        self._expected_chain_id: str | None = None
        self._chain_id_authoritative = False
        self._chain_id_epoch = 0
        self._verified_sessions: weakref.WeakSet[SubstrateSession[C]] = weakref.WeakSet()
        self._sessions: dict[Endpoint, SubstrateSession[C]] = {}
        self._last_used: dict[Endpoint, float] = {}

    def read(self, read: Callable[[C], Awaitable[T]]) -> T:
        """Run `read` against the client of one endpoint and return its result."""
        with self._lock:
            self._close_idle_sessions()
            budget = _Budget(self._monotonic() + self.timeout)
            endpoint, result = self._answer(read, self.pool.attempt_order(), budget)
            self.pool.succeeded(endpoint)
            return result

    def read_head(self, read: Callable[[C], Awaitable[int]], watch: HeadWatch) -> int:
        """
        Run the chain head read `read` and return the head of the first endpoint that is not behind.

        The read goes to the endpoints as in `read`, using the pool's order combined with
        `watch.cooldowns()`. While the head of the endpoint that answers keeps rising, that is
        all. When `watch` finds that this head has stood still, or is below a head already
        returned, the other eligible endpoints out of cooldown are asked for theirs concurrently.
        If the primary endpoint now trails the highest comparison answer by more than
        `max_lag_blocks`, it is re-read once to avoid blaming it for time skew. Each endpoint
        still more than `max_lag_blocks` below the highest answer gets a lag cooldown on `watch`
        and counts as `EndpointFailure.BEHIND`, and the read returns the head of the first
        endpoint that is left. When no other endpoint answers a higher head, as on a chain that
        has stopped, no endpoint is marked behind and the read returns the head it has.

        The comparison has a deadline of its own, the reader's timeout again for all the other
        endpoints together, because an endpoint that is behind is often slow as well and would
        leave them none of the read's. Worst-case blocking time is up to `3 * self.timeout`:
        the primary read, the concurrent comparison, and the optional warm re-read of the primary
        when time moved during the comparison (plus up to 20 s refusal wait on the primary read).
        An endpoint that fails the comparison's read fails as in `read`, but the head read does
        not fail with it. The comparison's reads do not count as reads the endpoints served.
        """
        with self._lock:
            self._close_idle_sessions()
            epoch_start = self._current_chain_id_epoch()
            cooldowns = watch.cooldowns()
            order = self.pool.attempt_order(extra_cooldowns=cooldowns)
            budget = _Budget(self._monotonic() + self.timeout)
            endpoint, head = self._answer(read, order, budget)
            if self._current_chain_id_epoch() != epoch_start:
                watch.reset()
                epoch_start = self._current_chain_id_epoch()
            answered_at = self._monotonic()
            due = watch.observe(endpoint, head, answered_at)
            if due:
                candidates = [
                    other
                    for other in self.pool.ready_endpoints(extra_cooldowns=watch.cooldowns())
                    if other != endpoint
                    and (
                        (other in self._sessions and self._sessions[other].usable)
                        or self.pool.connect_delay(other) == 0.0
                    )
                ]
                if candidates:
                    selected, selected_head, compared = self._first_not_behind(
                        read, watch, endpoint, head, answered_at, candidates, epoch_start
                    )
                    if compared or selected != endpoint:
                        self.pool.succeeded(selected, stream=watch)
                    endpoint, head = selected, selected_head
            elif not watch.is_suspect(endpoint):
                self.pool.succeeded(endpoint, stream=watch)
            watch.returned(head)
            return head

    def close(self) -> None:
        """Close every connection; the next read opens a new one."""
        with self._lock:
            for endpoint in list(self._sessions):
                self._drop_session(endpoint)

    def _ensure_session(self, endpoint: Endpoint, budget: _Budget | None = None) -> SubstrateSession[C]:
        session = self._sessions.get(endpoint)
        if session is not None and session.usable:
            return session
        if session is not None:
            with self._chain_id_lock:
                self._verified_sessions.discard(session)
        if budget is not None:
            # Waiting out a refusal is not the read's time: the endpoint asked for it.
            wait = min(self.pool.connect_delay(endpoint), budget.refusal_wait_left)
            if wait > 0:
                self._sleep(wait)
                budget.refusal_wait_left -= wait
                budget.deadline += wait
        session = SubstrateSession(self._client_factory(endpoint.url))
        self._sessions[endpoint] = session
        return session

    def _current_chain_id_epoch(self) -> int:
        with self._chain_id_lock:
            return self._chain_id_epoch

    def _session_verified(self, session: SubstrateSession[C] | None) -> bool:
        if self._chain_identity is None:
            return True
        if session is None:
            return False
        with self._chain_id_lock:
            return session in self._verified_sessions

    def _checked_read(
        self, endpoint: Endpoint, session: SubstrateSession[C], read: Callable[[C], Awaitable[T]]
    ) -> Callable[[C], Awaitable[T]]:
        """Wrap `read` to verify the session's chain identity once before its first read."""
        chain_identity = self._chain_identity
        if chain_identity is None:
            return read
        with self._chain_id_lock:
            if session in self._verified_sessions:
                return read

        async def checked(client: C) -> T:
            try:
                chain_id = await chain_identity(client)
            except bittensor.ChainError as error:
                # The check is not the caller's read, so an error answer to it shows the endpoint cannot serve reads.
                raise EndpointFaultError(str(error)) from error
            if not session.usable:
                return await read(client)
            # Only acquire `_chain_id_lock` here — never `self._lock` from inside a session loop.
            with self._chain_id_lock:
                if session.usable:
                    if chain_id is not None:
                        if endpoint == self.pool.endpoints[0]:
                            replaced = self._expected_chain_id is not None and self._expected_chain_id != chain_id
                            self._expected_chain_id = chain_id
                            self._chain_id_authoritative = True
                            if replaced:
                                self._chain_id_epoch += 1
                                self._verified_sessions.clear()
                        elif self._expected_chain_id is None:
                            self._expected_chain_id = chain_id
                        elif chain_id != self._expected_chain_id:
                            msg = (
                                f"Chain endpoint {endpoint.role} ({endpoint.display_url}) serves chain "
                                f"{chain_id!r}, expected {self._expected_chain_id!r}"
                            )
                            raise EndpointFaultError(msg)
                    self._verified_sessions.add(session)
            return await read(client)

        return checked

    def _answer(
        self, read: Callable[[C], Awaitable[T]], endpoints: Iterable[Endpoint], budget: _Budget
    ) -> tuple[Endpoint, T]:
        """
        Run `read` against `endpoints` in order and return the first to finish it, with its result.

        Each endpoint's failure is recorded with the pool. The caller records the success.
        """
        last_error: BaseException | None = None
        for endpoint in endpoints:
            if budget.deadline <= self._monotonic():
                break
            session = self._ensure_session(endpoint, budget)
            time_left = budget.deadline - self._monotonic()
            try:
                result = session.run(self._checked_read(endpoint, session, read), timeout=time_left)
            except DeadlineExceededError as error:
                raise self._timed_out(endpoint, time_left) from error
            except BaseException as error:
                if _block_not_on_endpoint(error):
                    self._last_used[endpoint] = self._monotonic()
                    last_error = error
                    continue
                failure = _endpoint_failure(error)
                self._after_error(endpoint, session, error, failure)
                if failure is None:
                    raise
                last_error = error
                continue
            self._last_used[endpoint] = self._monotonic()
            return endpoint, result
        if last_error is None:
            msg = f"No time was left to read from pool {self.pool.name!r}"
            raise ChainReadTimeoutError(msg)
        raise last_error

    def _handle_comparison_error(self, endpoint: Endpoint, session: SubstrateSession[C], error: BaseException) -> None:
        if _block_not_on_endpoint(error):
            self._last_used[endpoint] = self._monotonic()
        else:
            failure = _endpoint_failure(error)
            self._after_error(endpoint, session, error, failure)
            if failure is None and not isinstance(error, (bittensor.BittensorError, OSError, WebSocketException)):
                raise
        logger.debug(
            "Chain endpoint did not answer a head comparison",
            pool=self.pool.name,
            endpoint=endpoint.role,
            error=str(error),
        )

    def _first_not_behind(
        self,
        read: Callable[[C], Awaitable[int]],
        watch: HeadWatch,
        primary: Endpoint,
        primary_head: int,
        answered_at: float,
        candidates: list[Endpoint],
        epoch_start: int,
    ) -> tuple[Endpoint, int, bool]:
        """
        Compare `primary` against `candidates` concurrently and return the first endpoint not behind.

        Returns `(endpoint, head, compared)` where `compared` is True when at least two endpoints
        answered the comparison.
        """
        heads: dict[Endpoint, int] = {primary: primary_head}
        prior_failures = {endpoint: self.pool.consecutive_failures(endpoint) for endpoint in (primary, *candidates)}
        sessions: dict[Endpoint, SubstrateSession[C]] = {}
        futures: dict[Endpoint, concurrent.futures.Future[int]] = {}
        handled: set[Endpoint] = set()
        try:
            for other in candidates:
                session = self._ensure_session(other, budget=None)
                try:
                    future = session.start(self._checked_read(other, session, read))
                except BaseException:
                    self._drop_session(other)
                    raise
                sessions[other] = session
                futures[other] = future
            _, not_done = concurrent.futures.wait(futures.values(), timeout=self.timeout)
            for other, future in futures.items():
                if future in not_done:
                    handled.add(other)
                    future.cancel()
                    self._timed_out(other, self.timeout)
            for other in candidates:
                if other in handled:
                    continue
                handled.add(other)
                future = futures[other]
                session = sessions[other]
                try:
                    heads[other] = future.result()
                except BaseException as error:
                    self._handle_comparison_error(other, session, error)
                    continue
                self._last_used[other] = self._monotonic()
        finally:
            for other, future in futures.items():
                if other not in handled:
                    future.cancel()
                    self._drop_session(other)

        if self._current_chain_id_epoch() != epoch_start:
            watch.reset()
            for endpoint in list(heads):
                if not self._session_verified(self._sessions.get(endpoint)):
                    del heads[endpoint]
            if not heads:
                msg = f"No endpoint verified for chain {self._expected_chain_id!r} in pool {self.pool.name!r}"
                raise EndpointFaultError(msg)
            if primary in heads:
                watch.observe(primary, heads[primary], self._monotonic())
            first = next(endpoint for endpoint in self.pool.endpoints if endpoint in heads)
            return first, heads[first], False

        # Re-read primary once if time moved while candidates answered, so chain growth is not misread as lag.
        if len(heads) >= 2 and self._monotonic() > answered_at:
            other_max = max(h for ep, h in heads.items() if ep != primary)
            if heads[primary] < other_max - watch.max_lag_blocks:
                primary_session = self._sessions.get(primary)
                if primary_session is not None and primary_session.usable:
                    try:
                        refreshed = primary_session.run(
                            self._checked_read(primary, primary_session, read), timeout=self.timeout
                        )
                    except DeadlineExceededError:
                        self._timed_out(primary, self.timeout)
                        del heads[primary]
                    except BaseException as error:
                        self._handle_comparison_error(primary, primary_session, error)
                        del heads[primary]
                    else:
                        self._last_used[primary] = self._monotonic()
                        heads[primary] = refreshed
                        if refreshed >= other_max - watch.max_lag_blocks:
                            # Do not judge earlier backup answers against a newer primary read.
                            watch.observe(primary, refreshed, self._monotonic())
                            return primary, refreshed, True

        now = self._monotonic()
        behind = watch.compare(
            heads,
            now,
            prior_failures=prior_failures,
            complete=len(heads) == len(self.pool.endpoints),
        )
        if behind:
            ahead = max(heads, key=heads.__getitem__)
            for endpoint in behind:
                self.pool.clear_failures(endpoint)
                increment_endpoint_failures(self.pool.name, endpoint.role, EndpointFailure.BEHIND.value)
                count, until = watch.lag_state(endpoint)
                cooldown_seconds = max(0.0, until - now)
                logger.warning(
                    "Chain endpoint is behind another endpoint of its pool",
                    pool=self.pool.name,
                    endpoint=endpoint.role,
                    url=endpoint.display_url,
                    head=heads[endpoint],
                    ahead_endpoint=ahead.role,
                    ahead_head=heads[ahead],
                    failures_in_a_row=count,
                    cooldown_seconds=cooldown_seconds,
                )
        first = next(endpoint for endpoint in self.pool.endpoints if endpoint in heads and endpoint not in behind)
        return first, heads[first], len(heads) >= 2

    def _timed_out(self, endpoint: Endpoint, time_left: float) -> ChainReadTimeoutError:
        """Drop the connection a read ran out of time on, failing `endpoint` if it had a fair share of the time."""
        self._drop_session(endpoint)
        source = f"Chain endpoint {endpoint.role} ({endpoint.display_url}) of pool {self.pool.name!r}"
        if time_left < self.timeout * TIMEOUT_BLAME_SHARE:
            return ChainReadTimeoutError(
                f"{source} did not finish the read in the {time_left:.1f} s left of the read's {self.timeout:g} s"
            )
        self.pool.failed(endpoint, EndpointFailure.TIMEOUT)
        return ChainReadTimeoutError(f"{source} did not finish the read within {self.timeout:g} s")

    def _after_error(
        self,
        endpoint: Endpoint,
        session: SubstrateSession[C],
        error: BaseException,
        failure: EndpointFailure | None,
    ) -> None:
        """Fail the endpoint for its own failures, and keep its connection only after an error it answered with."""
        if failure is not None:
            retry_after = error.retry_after if isinstance(error, bittensor.RpcPolicyError) else None
            self.pool.failed(endpoint, failure, retry_after=retry_after)
        if failure is None and isinstance(error, bittensor.ChainError) and session.usable:
            self._last_used[endpoint] = self._monotonic()
            return
        self._drop_session(endpoint)

    def _close_idle_sessions(self) -> None:
        now = self._monotonic()
        for endpoint in list(self._sessions):
            if now - self._last_used.get(endpoint, now) >= self._idle_close_seconds:
                self._drop_session(endpoint)

    def _drop_session(self, endpoint: Endpoint) -> None:
        session = self._sessions.pop(endpoint, None)
        self._last_used.pop(endpoint, None)
        if session is not None:
            with self._chain_id_lock:
                self._verified_sessions.discard(session)
            session.abandon()


def _endpoint_failure(error: BaseException) -> EndpointFailure | None:
    """The endpoint's failure `error` shows, or None when the error is not the endpoint's."""
    failure = _transport_failure(error)
    if failure is None and isinstance(error, bittensor.ChainError):
        # The SDK raises a reconnect it could not complete, such as a handshake a proxy in front of
        # a restarting node rejects with HTTP 503, as a ChainError caused by the transport's error.
        failure = next(filter(None, map(_transport_failure, _causes(error))), None)
    if failure is None and isinstance(error, EndpointFaultError):
        failure = EndpointFailure.ERROR_ANSWER
    return failure


def _transport_failure(error: BaseException) -> EndpointFailure | None:
    if isinstance(error, bittensor.RpcPolicyError):
        return EndpointFailure.REFUSED
    if isinstance(error, TimeoutError):
        return EndpointFailure.TIMEOUT
    if isinstance(error, (bittensor.RpcConnectionError, OSError, WebSocketException)):
        return EndpointFailure.CONNECTION
    return None


def _block_not_on_endpoint(error: BaseException) -> bool:
    if isinstance(error, BlockNotOnEndpointError):
        return True
    if isinstance(error, EndpointFaultError):
        return False
    return isinstance(error, bittensor.ChainError) and str(error).startswith(SDK_MISSING_BLOCK_MESSAGES)


def _causes(error: BaseException) -> Iterator[BaseException]:
    seen = {id(error)}
    cause = error.__cause__
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        yield cause
        cause = cause.__cause__
