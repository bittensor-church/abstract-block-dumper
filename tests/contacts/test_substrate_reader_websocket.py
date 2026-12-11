"""`SubstrateReader` with the real SDK client against local WebSocket endpoints that misbehave."""

from __future__ import annotations

import asyncio
import socket
import threading
import time
from collections.abc import Iterator

import bittensor
import pytest
from websockets.asyncio.server import ServerConnection, serve

from abstract_block_dumper.v1.endpoints import EndpointPool, SubstrateReader, pinned_client


@pytest.fixture
def silent_endpoint() -> Iterator[str]:
    """A WebSocket endpoint that accepts connections and never answers a request."""
    started = threading.Event()
    port: list[int] = []
    loop = asyncio.new_event_loop()
    stop = asyncio.Event()

    async def never_answer(connection: ServerConnection) -> None:
        await connection.wait_closed()

    async def run() -> None:
        async with serve(never_answer, "127.0.0.1", 0) as server:
            port.append(server.sockets[0].getsockname()[1])
            started.set()
            await stop.wait()

    thread = threading.Thread(target=loop.run_until_complete, args=(run(),), daemon=True)
    thread.start()
    assert started.wait(5)
    yield f"ws://127.0.0.1:{port[0]}"
    loop.call_soon_threadsafe(stop.set)
    thread.join(5)


@pytest.fixture
def closed_endpoint() -> str:
    """A WebSocket URL on a local port nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return f"ws://127.0.0.1:{port}"


async def _head(client: bittensor.Client) -> int:
    return await client.block()


def test_a_read_from_a_silent_endpoint_fails_at_its_deadline_not_after_the_sdk_retries(silent_endpoint):
    reader = SubstrateReader(EndpointPool("chain", [silent_endpoint]), timeout=1.0, client_factory=pinned_client)

    started = time.monotonic()
    with pytest.raises(TimeoutError, match=r"Chain endpoint main \(ws://127.0.0.1:\d+\) of pool 'chain' did not"):
        reader.read(_head)

    assert 0.9 < time.monotonic() - started < 3
    reader.close()


def test_a_closed_port_moves_the_same_read_to_the_next_endpoint(closed_endpoint, silent_endpoint):
    pool = EndpointPool("chain", [closed_endpoint, silent_endpoint])
    reader = SubstrateReader(pool, timeout=1.0, client_factory=pinned_client)

    with pytest.raises(TimeoutError, match=r"Chain endpoint backup-1 \(ws://127.0.0.1:\d+\) of pool 'chain'"):
        reader.read(_head)

    assert [endpoint.url for endpoint in pool.attempt_order()] == [closed_endpoint, silent_endpoint]
    reader.close()
