from __future__ import annotations

from collections.abc import Awaitable, Sequence
from typing import TYPE_CHECKING, Final

import bittensor
from bittensor.settings import resolve_endpoint

from abstract_block_dumper._internal.numeric import is_non_negative_integer
from abstract_block_dumper._internal.providers.endpoint_pool import EndpointPool
from abstract_block_dumper._internal.providers.head_watch import (
    HEAD_STALL_SECONDS,
    MAX_HEAD_LAG_BLOCKS,
    HeadWatch,
)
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
    When `max_lag_blocks` is `None`, head lag checks are disabled and reads go through `SubstrateReader.read`.

    Supports context manager protocol for safe connection cleanup:
        with bittensor_connection_client_factory("finney") as client:
            block = client.get_block()
    """

    def __init__(
        self,
        reader: SubstrateReader[bittensor.Client],
        *,
        max_lag_blocks: int | None = MAX_HEAD_LAG_BLOCKS,
        stall_seconds: float = HEAD_STALL_SECONDS,
    ) -> None:
        self._reader = reader
        if max_lag_blocks is None:
            self._latest_watch: HeadWatch | None = None
            self._finalized_watch: HeadWatch | None = None
        else:
            # The finalized head trails the latest one, so each is compared across endpoints on its own.
            self._latest_watch = HeadWatch(
                max_lag_blocks=max_lag_blocks,
                stall_seconds=stall_seconds,
                first_cooldown=reader.pool.first_cooldown,
                max_cooldown=reader.pool.max_cooldown,
            )
            self._finalized_watch = HeadWatch(
                max_lag_blocks=max_lag_blocks,
                stall_seconds=stall_seconds,
                first_cooldown=reader.pool.first_cooldown,
                max_cooldown=reader.pool.max_cooldown,
            )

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

    def seed_head(self, block_number: int, *, finalized: bool = False) -> None:
        """Seed the head watch with a known starting block so lag is detected immediately after restart."""
        watch = self._finalized_watch if finalized else self._latest_watch
        if watch is not None and is_non_negative_integer(block_number):
            watch.returned(block_number)

    def get_block(self, *, finalized: bool = False) -> int:
        """
        Return the current block number of the selected chain head.

        Each call reads the chain directly, so the caller always sees where the
        chain is now rather than the next entry of a buffered stream.
        """
        read = _finalized_head if finalized else _latest_head
        watch = self._finalized_watch if finalized else self._latest_watch
        if watch is None:
            return self._reader.read(read)
        return self._reader.read_head(read, watch)


def bittensor_connection_client_factory(
    network: str,
    fallback_endpoints: Sequence[str] = (),
    read_timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
    *,
    max_lag_blocks: int | None = MAX_HEAD_LAG_BLOCKS,
    stall_seconds: float = HEAD_STALL_SECONDS,
) -> BittensorConnectionClient:
    """
    Build a client reading `network` first and its `fallback_endpoints` in order when it fails or is behind them.

    Args:
        network: Bittensor network name or a `ws://` / `wss://` endpoint: the main endpoint.
        fallback_endpoints: Endpoints of the same chain, in the order reads fall back to them.
        read_timeout: Seconds one read may take, connecting included.
        max_lag_blocks: Maximum block lag before an endpoint is skipped, or `None` to disable lag checks.
        stall_seconds: Seconds a head may stand still before comparing with other endpoints.

    Raises:
        ValueError: An endpoint is neither a known network name nor a `ws://` / `wss://` URL.

    """
    for url in (network, *fallback_endpoints):
        resolve_endpoint(url)
    pool = EndpointPool(SCHEDULER_POOL_NAME, [network, *fallback_endpoints])
    reader = SubstrateReader(pool, timeout=read_timeout, client_factory=pinned_client)
    return BittensorConnectionClient(reader, max_lag_blocks=max_lag_blocks, stall_seconds=stall_seconds)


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
