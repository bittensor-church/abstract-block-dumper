"""`SubstrateReader` with the real SDK client against local WebSocket endpoints that misbehave."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import bittensor
import pytest
import structlog
from websockets.asyncio.server import ServerConnection, serve

from abstract_block_dumper.v1.endpoints import EndpointPool, HeadWatch, SubstrateReader, pinned_client

MINIMAL_V14_METADATA_HEX = "0x6d6574610e000000000000"
GENESIS_A = "0x" + "aa" * 32
GENESIS_B = "0x" + "bb" * 32


@contextmanager
def _rpc_endpoint(head: int, *, genesis_hash: str = GENESIS_A) -> Iterator[tuple[str, list[tuple[str, list[object]]]]]:
    """A local WebSocket JSON-RPC endpoint serving a fixed head and genesis hash."""
    started = threading.Event()
    port: list[int] = []
    calls: list[tuple[str, list[object]]] = []
    loop = asyncio.new_event_loop()
    stop = asyncio.Event()

    async def handle(connection: ServerConnection) -> None:
        async for raw in connection:
            request = json.loads(raw)
            method = request["method"]
            params = request.get("params", [])
            calls.append((method, params))
            request_id = request["id"]
            if method == "state_getRuntimeVersion":
                result: object = {
                    "specVersion": 1,
                    "transactionVersion": 1,
                    "apis": [],
                    "implName": "test",
                    "specName": "test",
                    "authoringVersion": 1,
                    "implVersion": 1,
                    "stateVersion": 1,
                }
            elif method == "chain_getBlockHash":
                result = genesis_hash
            elif method == "chain_getFinalizedHead":
                result = genesis_hash
            elif method == "state_call":
                result = "0x00"
            elif method == "state_getMetadata":
                result = MINIMAL_V14_METADATA_HEX
            elif method == "chain_getHeader":
                result = {
                    "number": hex(head),
                    "parentHash": "0x" + "00" * 32,
                    "stateRoot": "0x" + "00" * 32,
                    "extrinsicsRoot": "0x" + "00" * 32,
                    "digest": {"logs": []},
                }
            else:
                result = None
            await connection.send(json.dumps({"jsonrpc": "2.0", "id": request_id, "result": result}))

    async def run() -> None:
        async with serve(handle, "127.0.0.1", 0) as server:
            port.append(server.sockets[0].getsockname()[1])
            started.set()
            await stop.wait()

    thread = threading.Thread(target=loop.run_until_complete, args=(run(),), daemon=True)
    thread.start()
    assert started.wait(5)
    try:
        yield f"ws://127.0.0.1:{port[0]}", calls
    finally:
        loop.call_soon_threadsafe(stop.set)
        thread.join(5)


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


def _isolate_token_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, urls: list[str]) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("BTCLI_TOKEN_SYMBOLS_CACHE", str(tmp_path / "tokens.json"))
    for url in urls:
        bittensor.config.save_token_symbols(url, {})


async def _head(client: bittensor.Client) -> int:
    return await client.block()


def test_a_read_from_a_silent_endpoint_fails_at_its_deadline_not_after_the_sdk_retries(silent_endpoint):
    reader = SubstrateReader(EndpointPool("chain", [silent_endpoint]), timeout=1.0, client_factory=pinned_client)

    try:
        started = time.monotonic()
        with pytest.raises(TimeoutError, match=r"Chain endpoint main \(ws://127.0.0.1:\d+\) of pool 'chain' did not"):
            reader.read(_head)

        assert 0.9 < time.monotonic() - started < 3
    finally:
        reader.close()


def test_a_closed_port_moves_the_same_read_to_the_next_endpoint(closed_endpoint, silent_endpoint):
    pool = EndpointPool("chain", [closed_endpoint, silent_endpoint])
    reader = SubstrateReader(pool, timeout=1.0, client_factory=pinned_client)

    try:
        with pytest.raises(TimeoutError, match=r"Chain endpoint backup-1 \(ws://127.0.0.1:\d+\) of pool 'chain'"):
            reader.read(_head)

        assert [endpoint.url for endpoint in pool.attempt_order()] == [closed_endpoint, silent_endpoint]
    finally:
        reader.close()


def test_read_head_skips_silent_backup_without_starving_ahead_backup(monkeypatch, tmp_path, silent_endpoint):
    with (
        _rpc_endpoint(1000, genesis_hash=GENESIS_A) as (lagging_main, main_calls),
        _rpc_endpoint(1050, genesis_hash=GENESIS_A) as (ahead_backup, ahead_calls),
    ):
        _isolate_token_cache(monkeypatch, tmp_path, [lagging_main, silent_endpoint, ahead_backup])
        pool = EndpointPool("chain", [lagging_main, silent_endpoint, ahead_backup])
        watch = HeadWatch(max_lag_blocks=2, stall_seconds=0.05, compare_interval=0.0)
        reader = SubstrateReader(pool, timeout=1.0, client_factory=pinned_client)
        try:
            assert reader.read_head(_head, watch) == 1000
            time.sleep(0.06)

            started = time.monotonic()
            assert reader.read_head(_head, watch) == 1050
            elapsed = time.monotonic() - started
            assert 0.9 < elapsed < 3.0

            # Silent backup failed alone; lagging main is marked behind on the watch with a ~60 s cooldown.
            assert pool.consecutive_failures(pool.endpoints[1]) == 1
            count, until = watch.lag_state(pool.endpoints[0])
            assert count == 1
            assert 59.0 <= until - started <= 63.0
            order = [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=watch.cooldowns())]
            assert order[0] == "backup-2"
            assert set(order[1:]) == {"main", "backup-1"}

            # Next read keeps serving directly from the ahead backup.
            # Main had 3 latest-head reads: baseline, stalled read, and anti-time-skew re-read after the 1 s comparison.
            assert reader.read_head(_head, watch) == 1050
            assert main_calls.count(("chain_getHeader", [None])) == 3
            assert ahead_calls.count(("chain_getHeader", [None])) == 2
        finally:
            reader.close()


def test_read_head_rejects_backup_serving_different_genesis_hash(monkeypatch, tmp_path):
    with (
        _rpc_endpoint(1000, genesis_hash=GENESIS_A) as (main_ws, main_calls),
        _rpc_endpoint(5000, genesis_hash=GENESIS_B) as (wrong_chain_ws, wrong_calls),
    ):
        _isolate_token_cache(monkeypatch, tmp_path, [main_ws, wrong_chain_ws])
        pool = EndpointPool("chain", [main_ws, wrong_chain_ws])
        watch = HeadWatch(max_lag_blocks=2, stall_seconds=0.05, compare_interval=0.0)
        reader = SubstrateReader(pool, timeout=1.0, client_factory=pinned_client)
        try:
            assert reader.read_head(_head, watch) == 1000
            time.sleep(0.06)

            # Wrong-genesis backup fails as EndpointFaultError before returning its inflated head.
            with structlog.testing.capture_logs() as logs:
                assert reader.read_head(_head, watch) == 1000
            assert pool.consecutive_failures(pool.endpoints[1]) == 1
            assert watch.lag_state(pool.endpoints[0]) == (0, float("-inf"))
            assert wrong_calls.count(("chain_getBlockHash", [0])) == 2
            assert wrong_calls.count(("chain_getHeader", [None])) == 0
            assert main_calls.count(("chain_getHeader", [None])) == 2
            assert any(entry.get("failure") == "error_answer" and entry.get("endpoint") == "backup-1" for entry in logs)
        finally:
            reader.close()


def test_read_head_handles_mixed_lagging_silent_wrong_genesis_and_ahead_pool(monkeypatch, tmp_path, silent_endpoint):
    with (
        _rpc_endpoint(1000, genesis_hash=GENESIS_A) as (lagging_main, main_calls),
        _rpc_endpoint(5000, genesis_hash=GENESIS_B) as (wrong_chain_ws, wrong_calls),
        _rpc_endpoint(1050, genesis_hash=GENESIS_A) as (ahead_backup, ahead_calls),
    ):
        _isolate_token_cache(monkeypatch, tmp_path, [lagging_main, silent_endpoint, wrong_chain_ws, ahead_backup])
        pool = EndpointPool("chain", [lagging_main, silent_endpoint, wrong_chain_ws, ahead_backup])
        watch = HeadWatch(max_lag_blocks=2, stall_seconds=0.05, compare_interval=0.0)
        reader = SubstrateReader(pool, timeout=1.0, client_factory=pinned_client)
        try:
            assert reader.read_head(_head, watch) == 1000
            time.sleep(0.06)

            started = time.monotonic()
            with structlog.testing.capture_logs() as logs:
                assert reader.read_head(_head, watch) == 1050
            assert 0.9 < time.monotonic() - started < 3.0

            main, silent, wrong, ahead = pool.endpoints
            count, until = watch.lag_state(main)
            assert count == 1
            assert 59.0 <= until - started <= 63.0
            assert pool.consecutive_failures(silent) == 1
            assert pool.consecutive_failures(wrong) == 1
            assert pool.consecutive_failures(ahead) == 0
            assert wrong_calls.count(("chain_getBlockHash", [0])) == 2
            assert wrong_calls.count(("chain_getHeader", [None])) == 0
            assert main_calls.count(("chain_getHeader", [None])) == 3
            assert ahead_calls.count(("chain_getHeader", [None])) == 1
            assert any(entry.get("failure") == "timeout" and entry.get("endpoint") == "backup-1" for entry in logs)
            assert any(entry.get("failure") == "error_answer" and entry.get("endpoint") == "backup-2" for entry in logs)
            order = [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=watch.cooldowns())]
            assert order[0] == "backup-3"
        finally:
            reader.close()
