"""How the SDK reports the endpoint failures and missing blocks `SubstrateReader` tells apart."""

from __future__ import annotations

import asyncio
from http import HTTPStatus

import pytest
from bittensor._substrate import _public_request_error
from bittensor._transport.errors import SubstrateRequestException
from bittensor._transport.interface import SubstrateConnection
from bittensor._transport.rpc import _default_connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response

from abstract_block_dumper._internal.providers.endpoint_pool import EndpointFailure
from abstract_block_dumper._internal.providers.substrate_reader import _block_not_on_endpoint, _endpoint_failure


def _public(error: SubstrateRequestException) -> Exception:
    """`error` as `RpcSubstrate` raises it to the SDK's callers."""
    try:
        raise _public_request_error(error) from error
    except Exception as public:  # noqa: BLE001
        return public


def test_a_handshake_rejected_with_http_503_is_a_connection_failure():
    def unavailable(connection: ServerConnection, _request: Request) -> Response:
        return connection.respond(HTTPStatus.SERVICE_UNAVAILABLE, "node restarting\n")

    async def reconnect() -> SubstrateRequestException:
        async with serve(lambda _connection: asyncio.sleep(0), "127.0.0.1", 0, process_request=unavailable) as server:
            port = server.sockets[0].getsockname()[1]
            with pytest.raises(SubstrateRequestException) as rejected:
                await _default_connect(f"ws://127.0.0.1:{port}")
            return rejected.value

    public = _public(asyncio.run(reconnect()))

    assert str(public).startswith("RPC endpoint rejected the WebSocket handshake (HTTP 503)")
    assert _endpoint_failure(public) is EndpointFailure.CONNECTION


@pytest.mark.parametrize(
    "lookup",
    [lambda connection: connection.get_block_hash(5), lambda connection: connection.get_block_number("0xab")],
    ids=["number", "hash"],
)
def test_a_block_the_node_does_not_have_is_a_missing_block(lookup):
    class NodeWithoutTheBlock:
        async def request(self, _method: str, _params: list) -> None:
            return None

    async def look_up() -> SubstrateRequestException:
        connection = SubstrateConnection("ws://127.0.0.1:1", ss58_format=42)
        connection._session = NodeWithoutTheBlock()
        with pytest.raises(SubstrateRequestException) as missing:
            await lookup(connection)
        return missing.value

    public = _public(asyncio.run(look_up()))

    assert _block_not_on_endpoint(public)
    assert _endpoint_failure(public) is None
