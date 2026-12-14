"""Chain reads with a deadline, each sent to the first endpoint of an `EndpointPool` that answers."""

from __future__ import annotations

import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from typing import Final, Generic, TypeVar

import bittensor
from websockets.exceptions import WebSocketException

from abstract_block_dumper._internal.providers.endpoint_pool import (
    REFUSAL_WAIT_CEILING_SECONDS,
    Endpoint,
    EndpointFailure,
    EndpointPool,
)
from abstract_block_dumper._internal.providers.substrate_session import (
    AsyncClient,
    DeadlineExceededError,
    SubstrateSession,
)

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


def pinned_client(url: str) -> bittensor.Client:
    """
    An SDK client of `url` alone, without fallback or archive endpoints of the SDK's own.

    `url` is a network name or a `ws://` / `wss://` endpoint.
    """
    return bittensor.Client(network=url, fallback_endpoints=[], archive_endpoints=[])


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
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Read through `pool`, `timeout` seconds per read, with SDK clients `client_factory` makes from URLs."""
        self.pool = pool
        self.timeout = timeout
        self._client_factory = client_factory
        self._idle_close_seconds = idle_close_seconds
        self._monotonic = monotonic
        self._sleep = sleep
        self._lock = threading.Lock()
        self._sessions: dict[Endpoint, SubstrateSession[C]] = {}
        self._last_used: dict[Endpoint, float] = {}

    def read(self, read: Callable[[C], Awaitable[T]]) -> T:
        """Run `read` against the client of one endpoint and return its result."""
        with self._lock:
            self._close_idle_sessions()
            deadline = self._monotonic() + self.timeout
            refusal_wait_left = REFUSAL_WAIT_CEILING_SECONDS
            last_error: BaseException | None = None
            for endpoint in self.pool.attempt_order():
                if deadline <= self._monotonic():
                    break
                session = self._sessions.get(endpoint)
                if session is None or not session.usable:
                    # Waiting out a refusal is not the read's time: the endpoint asked for it.
                    wait = min(self.pool.connect_delay(endpoint), refusal_wait_left)
                    if wait > 0:
                        self._sleep(wait)
                        refusal_wait_left -= wait
                        deadline += wait
                    session = SubstrateSession(self._client_factory(endpoint.url))
                    self._sessions[endpoint] = session
                time_left = deadline - self._monotonic()
                try:
                    result = session.run(read, timeout=time_left)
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
                self.pool.succeeded(endpoint)
                return result
            if last_error is None:
                msg = f"No time was left to read from pool {self.pool.name!r}"
                raise ChainReadTimeoutError(msg)
            raise last_error

    def close(self) -> None:
        """Close every connection; the next read opens a new one."""
        with self._lock:
            for endpoint in list(self._sessions):
                self._drop_session(endpoint)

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
