"""An in-memory chain served by several endpoints, each of which can be made to fail."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field

import bittensor
from bittensor._substrate import _public_request_error
from bittensor._transport.errors import SubstrateRequestException
from bittensor._transport.rpc import classify_rpc_error
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response


@dataclass
class FakeChain:
    """
    Chain heads and the behaviour of each endpoint that serves them.

    An endpoint in `unreachable` fails to connect, one in `refusing` refuses this source with the
    `Retry-After` it maps to, and one in `silent` connects but never answers a read. One in
    `rejecting_reconnects` fails reads as the SDK does once a proxy rejects its reconnects with
    HTTP 503, one in `erring` answers every read with a JSON-RPC internal error, one in
    `erring_genesis` answers only the request for its genesis hash with that error, and one in `heads`
    has blocks only up to the head it maps to and answers that as its head: an endpoint behind the
    chain, or one ahead of the other endpoints. Its finalized head trails its head as the chain's does.
    """

    head: int = 1000
    finalized_head: int = 998
    genesis_hash: str = "0x0"
    genesis_hashes: dict[str, str] = field(default_factory=dict)
    unreachable: set[str] = field(default_factory=set)
    refusing: dict[str, str | None] = field(default_factory=dict)
    silent: set[str] = field(default_factory=set)
    rejecting_reconnects: set[str] = field(default_factory=set)
    erring: set[str] = field(default_factory=set)
    erring_genesis: set[str] = field(default_factory=set)
    heads: dict[str, int] = field(default_factory=dict)
    finalized_heads: dict[str, int] = field(default_factory=dict)
    on_read: Callable[[str], None] | None = None
    connections: list[str] = field(default_factory=list)
    reads: list[str] = field(default_factory=list)
    closed: list[str] = field(default_factory=list)

    def client(self, url: str) -> FakeChainClient:
        """Client factory with the signature of `pinned_client`."""
        return FakeChainClient(self, url)


class FakeChainClient:
    """Async stand-in for the `bittensor.Client` of one endpoint of a `FakeChain`."""

    def __init__(self, chain: FakeChain, url: str) -> None:
        self.chain = chain
        self.url = url

    async def connect(self) -> None:
        self.chain.connections.append(self.url)
        if self.url in self.chain.unreachable:
            raise bittensor.RpcConnectionError(f"connection to {self.url} refused")
        if self.url in self.chain.refusing:
            raise bittensor.RpcPolicyError(
                f"{self.url} refused this source", status_code=429, retry_after=self.chain.refusing[self.url]
            )

    async def close(self) -> None:
        self.chain.closed.append(self.url)

    async def block(self) -> int:
        await self._serve_read()
        return self._head

    async def finalized_block(self) -> int:
        await self._serve_read()
        if self.url in self.chain.finalized_heads:
            return self.chain.finalized_heads[self.url]
        return max(0, self._head - (self.chain.head - self.chain.finalized_head))

    async def genesis_hash(self) -> str:
        if self.url in self.chain.erring_genesis:
            raise _error_answer({"code": -32603, "message": "Internal error"})
        return self.chain.genesis_hashes.get(self.url, self.chain.genesis_hash)

    async def block_hash(self, number: int) -> str:
        """The hash of block `number`, raising the SDK's error for a block past this endpoint's head."""
        await self._serve_read()
        if number > self._head:
            raise bittensor.ChainError(f"no block at height {number}")
        return f"0x{number:x}"

    @property
    def _head(self) -> int:
        return self.chain.heads.get(self.url, self.chain.head)

    async def _serve_read(self) -> None:
        if self.url in self.chain.silent:
            await asyncio.Event().wait()
        if self.url in self.chain.rejecting_reconnects:
            raise _rejected_reconnect_error()
        if self.url in self.chain.erring:
            raise _error_answer({"code": -32603, "message": "Internal error"})
        if self.chain.on_read is not None:
            self.chain.on_read(self.url)
        self.chain.reads.append(self.url)


def _error_answer(error: dict[str, object]) -> Exception:
    """The error `RpcSubstrate` raises for a JSON-RPC error answer, built by the SDK's own functions."""
    try:
        try:
            raise classify_rpc_error(error)
        except SubstrateRequestException as answer:
            raise _public_request_error(answer) from answer
    except Exception as public:  # noqa: BLE001
        return public


def _rejected_reconnect_error() -> bittensor.ChainError:
    """The error chain `RpcSubstrate` raises for a read whose reconnect a proxy rejected with HTTP 503."""
    handshake = InvalidStatus(Response(503, "Service Unavailable", Headers()))
    transport = SubstrateRequestException("RPC endpoint rejected the WebSocket handshake (HTTP 503)")
    transport.__cause__ = handshake
    error = bittensor.ChainError(str(transport))
    error.__cause__ = transport
    return error
