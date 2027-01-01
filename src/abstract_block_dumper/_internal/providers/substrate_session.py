"""
One async SDK client on an event loop of its own, so that every read has a deadline the SDK cannot outlast.

The SDK's blocking facade waits on its private loop with no deadline, and closing it does not end
a read waiting there: a read still connecting is never closed, and an open connection's close
waits for a peer that may never acknowledge it. A session instead has the calling thread wait on
the read itself, stop waiting at the deadline whatever the SDK is doing, and leave the client to
close in the background.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import threading
import weakref
from collections.abc import Awaitable, Callable
from typing import Final, Generic, Protocol, TypeVar

CLOSE_GRACE_SECONDS: Final = 15.0
"""How long an abandoned session waits for its client to close: longer than websockets gives a silent peer (10 s)."""

SESSION_THREAD_NAME: Final = "block-dumper-substrate-session"


class AsyncClient(Protocol):
    """The part of the SDK's async `Client` a session drives itself."""

    async def connect(self) -> object: ...

    async def close(self) -> None: ...


class DeadlineExceededError(TimeoutError):
    """A session's read did not finish within the time it was given."""


C = TypeVar("C", bound=AsyncClient)
T = TypeVar("T")


class SubstrateSession(Generic[C]):
    """
    One client and the event loop it runs on, on a daemon thread of its own.

    The first read connects the client within its own deadline. A read that times out or is
    interrupted, such as by a Celery soft time limit, abandons the session; one that raises
    leaves the choice to the caller. An abandoned session takes no more reads.
    """

    def __init__(self, client: C, *, close_grace_seconds: float = CLOSE_GRACE_SECONDS) -> None:
        self._client = client
        self._connected = False
        self._abandoned = False
        self._loop = asyncio.new_event_loop()
        stop = asyncio.Event()
        self._thread = threading.Thread(
            target=_serve,
            args=(self._loop, stop, client, close_grace_seconds),
            name=SESSION_THREAD_NAME,
            daemon=True,
        )
        self._thread.start()
        # The loop thread holds no reference to the session, so a session nobody holds ends its loop.
        self._finalizer = weakref.finalize(self, _stop_soon, self._loop, stop)

    @property
    def usable(self) -> bool:
        """Whether reads may still run: not abandoned, and its loop thread alive in this process."""
        return not self._abandoned and self._thread.is_alive()

    def start(self, read: Callable[[C], Awaitable[T]]) -> concurrent.futures.Future[T]:
        """Schedule `read` against the client on the session's loop and return its future."""
        if not self.usable:
            msg = "This substrate session was abandoned; reads need a new session"
            raise RuntimeError(msg)
        return asyncio.run_coroutine_threadsafe(self._attempt(read), self._loop)

    def run(self, read: Callable[[C], Awaitable[T]], timeout: float) -> T:
        """
        Run `read` against the client, within `timeout` seconds that include connecting it on first use.

        Raises `DeadlineExceededError` when `read` has not finished in time, and whatever `read`
        or the connection raised when it failed.
        """
        future = self.start(read)
        try:
            done, _ = concurrent.futures.wait((future,), timeout=timeout)
            if not done:
                msg = f"No answer within {timeout:g} s"
                raise DeadlineExceededError(msg)
        except BaseException:
            future.cancel()
            self.abandon()
            raise
        return future.result()

    def abandon(self) -> None:
        """Stop taking reads and close the client in the background; returns at once."""
        self._abandoned = True
        self._finalizer()

    async def _attempt(self, read: Callable[[C], Awaitable[T]]) -> T:
        if not self._connected:
            await self._client.connect()
            self._connected = True
        return await read(self._client)


def _serve(
    loop: asyncio.AbstractEventLoop, stop: asyncio.Event, client: AsyncClient, close_grace_seconds: float
) -> None:
    """Run `loop` until the session is abandoned, then close `client` and cancel whatever the SDK still has running."""

    async def serve() -> None:
        await stop.wait()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(client.close(), close_grace_seconds)

    with asyncio.Runner(loop_factory=lambda: loop) as runner:
        runner.run(serve())


def _stop_soon(loop: asyncio.AbstractEventLoop, stop: asyncio.Event) -> None:
    with contextlib.suppress(RuntimeError):  # the loop has already closed
        loop.call_soon_threadsafe(stop.set)
