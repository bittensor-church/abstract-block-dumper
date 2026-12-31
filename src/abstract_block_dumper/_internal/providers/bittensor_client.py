from __future__ import annotations

from collections.abc import Awaitable, Sequence
from typing import TYPE_CHECKING, Final

import bittensor
from bittensor.settings import resolve_endpoint

from abstract_block_dumper._internal.providers.endpoint_pool import EndpointPool
from abstract_block_dumper._internal.providers.head_watch import HeadWatch
from abstract_block_dumper._internal.providers.substrate_reader import (
    EndpointFaultError,
    SubstrateReader,
    pinned_client,
)

if TYPE_CHECKING:
    import types

DEFAULT_READ_TIMEOUT_SECONDS: Final = 10.0
"""How long one chain head read may take, connecting included; see `BLOCK_DUMPER_RPC_TIMEOUT`."""

SCHEDULER_POOL_NAME: Final = "scheduler"


class BittensorConnectionClient:
    """
    Reads the chain heads the scheduler follows, through a pool of endpoints of one chain.

    A head comes from the first endpoint that is not behind the others: see `SubstrateReader.read_head`.

    Supports context manager protocol for safe connection cleanup:
        with bittensor_connection_client_factory("finney") as client:
            block = client.get_block()
    """

    def __init__(self, reader: SubstrateReader[bittensor.Client]) -> None:
        self._reader = reader
        # The finalized head trails the latest one, so each is compared across endpoints on its own.
        self._latest_watch = HeadWatch()
        self._finalized_watch = HeadWatch()

    def __enter__(self) -> BittensorConnectionClient:
        """Context manager entry."""
        return self

    def __exit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc_val: BaseException | None,
        _exc_tb: types.TracebackType | None,
    ) -> None:
        """Context manager exit - ensures connections are closed."""
        self.close()

    def close(self) -> None:
        """Close every chain connection; the next read opens a new one."""
        self._reader.close()

    def get_block(self, *, finalized: bool = False) -> int:
        """
        Return the current block number of the selected chain head.

        Each call reads the chain directly, so the caller always sees where the
        chain is now rather than the next entry of a buffered stream.
        """
        if finalized:
            return self._reader.read_head(_finalized_head, self._finalized_watch)
        return self._reader.read_head(_latest_head, self._latest_watch)


def bittensor_connection_client_factory(
    network: str,
    fallback_endpoints: Sequence[str] = (),
    read_timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
) -> BittensorConnectionClient:
    """
    Build a client reading `network` first and its `fallback_endpoints` in order when it fails or is behind them.

    Args:
        network: Bittensor network name or a `ws://` / `wss://` endpoint: the main endpoint.
        fallback_endpoints: Endpoints of the same chain, in the order reads fall back to them.
        read_timeout: Seconds one read may take, connecting included.

    Raises:
        ValueError: An endpoint is neither a known network name nor a `ws://` / `wss://` URL.

    """
    for url in (network, *fallback_endpoints):
        resolve_endpoint(url)
    pool = EndpointPool(SCHEDULER_POOL_NAME, [network, *fallback_endpoints])
    return BittensorConnectionClient(SubstrateReader(pool, timeout=read_timeout, client_factory=pinned_client))


async def _latest_head(client: bittensor.Client) -> int:
    return await _answered_head(client.block())


async def _finalized_head(client: bittensor.Client) -> int:
    return await _answered_head(client.finalized_block())


async def _answered_head(head_read: Awaitable[int]) -> int:
    try:
        return await head_read
    except bittensor.ChainError as error:
        # A head read takes no parameters, so an error answer to it shows the endpoint cannot serve reads.
        raise EndpointFaultError(str(error)) from error
