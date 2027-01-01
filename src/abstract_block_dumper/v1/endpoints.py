"""
Chain reads through a main endpoint and its backups, each read within a deadline.

Example:
    from bittensor import Client
    from abstract_block_dumper.v1.endpoints import EndpointPool, SubstrateReader, pinned_client

    pool = EndpointPool("chain", ["wss://main.example:443", "wss://backup.example:443"])
    reader = SubstrateReader(pool, timeout=10, client_factory=pinned_client)

    async def head(client: Client) -> int:
        return await client.block()

    block = reader.read(head)

A chain head goes through `read_head` with a `HeadWatch` kept for that head, so that an endpoint
that answers but is behind the chain is skipped for a lag cooldown kept on that watch:

    finalized = HeadWatch()

    async def finalized_head(client: Client) -> int:
        return await client.finalized_block()

    block = reader.read_head(finalized_head, finalized)

`HEAD_COMPARE_INTERVAL_SECONDS`, `HEAD_STALL_SECONDS` and `MAX_HEAD_LAG_BLOCKS` hold the default
watch thresholds. `SubstrateReader` checks each connection's chain identity (genesis hash by
default) on first use so a backup serving another chain fails as `EndpointFaultError`.

`EndpointPool` only chooses endpoints and tracks transport health, so a project can drive it from
a transport of its own, such as an EVM JSON-RPC provider, reporting each outcome with `succeeded`
or `failed`; such a transport fails an endpoint that ran out of time only if it had
`TIMEOUT_BLAME_SHARE` of it. Pass `HeadWatch.cooldowns()` as `extra_cooldowns` when combining
per-head lag cooldowns with the pool's transport cooldowns.

"""

from abstract_block_dumper._internal.providers.endpoint_pool import (
    Endpoint,
    EndpointFailure,
    EndpointPool,
    redacted_url,
)
from abstract_block_dumper._internal.providers.head_watch import (
    HEAD_COMPARE_INTERVAL_SECONDS,
    HEAD_STALL_SECONDS,
    MAX_HEAD_LAG_BLOCKS,
    HeadWatch,
)
from abstract_block_dumper._internal.providers.substrate_reader import (
    TIMEOUT_BLAME_SHARE,
    BlockNotOnEndpointError,
    ChainReadTimeoutError,
    EndpointFaultError,
    SubstrateReader,
    pinned_client,
)

__all__ = [
    "HEAD_COMPARE_INTERVAL_SECONDS",
    "HEAD_STALL_SECONDS",
    "MAX_HEAD_LAG_BLOCKS",
    "TIMEOUT_BLAME_SHARE",
    "BlockNotOnEndpointError",
    "ChainReadTimeoutError",
    "Endpoint",
    "EndpointFaultError",
    "EndpointFailure",
    "EndpointPool",
    "HeadWatch",
    "SubstrateReader",
    "pinned_client",
    "redacted_url",
]
