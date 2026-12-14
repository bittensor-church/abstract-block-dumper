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

`EndpointPool` only chooses endpoints, so a project can drive it from a transport of its own,
such as an EVM JSON-RPC provider, reporting each outcome with `succeeded` or `failed`; such a
transport fails an endpoint that ran out of time only if it had `TIMEOUT_BLAME_SHARE` of it.

"""

from abstract_block_dumper._internal.providers.endpoint_pool import (
    Endpoint,
    EndpointFailure,
    EndpointPool,
    redacted_url,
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
    "TIMEOUT_BLAME_SHARE",
    "BlockNotOnEndpointError",
    "ChainReadTimeoutError",
    "Endpoint",
    "EndpointFaultError",
    "EndpointFailure",
    "EndpointPool",
    "SubstrateReader",
    "pinned_client",
    "redacted_url",
]
