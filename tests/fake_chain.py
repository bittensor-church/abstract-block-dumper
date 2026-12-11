"""An in-memory chain served by several endpoints, each of which can be made to fail."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

import bittensor


@dataclass
class FakeChain:
    """
    Chain heads and the behaviour of each endpoint that serves them.

    An endpoint in `unreachable` fails to connect, one in `refusing` refuses this source with the
    `Retry-After` it maps to, and one in `silent` connects but never answers a read.
    """

    head: int = 1000
    finalized_head: int = 998
    unreachable: set[str] = field(default_factory=set)
    refusing: dict[str, str | None] = field(default_factory=dict)
    silent: set[str] = field(default_factory=set)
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
        return self.chain.head

    async def finalized_block(self) -> int:
        await self._serve_read()
        return self.chain.finalized_head

    async def _serve_read(self) -> None:
        if self.url in self.chain.silent:
            await asyncio.Event().wait()
        self.chain.reads.append(self.url)
