import socket
from unittest.mock import patch

import pytest
from bittensor import RpcConnectionError
from celery import Celery

from abstract_block_dumper._internal.services.utils import get_bittensor_client, get_current_time_limit


def _noop() -> None:
    pass


@pytest.mark.parametrize(
    ("message_limits", "task_time_limit", "app_time_limit", "expected"),
    [
        ((60, 50), 120, 300, 60),
        (None, 120, 300, 120),
        ((None, 50), None, 300, 300),
        ((None, 50), None, None, None),
    ],
    ids=["limit sent with the message", "task default", "app default", "no hard limit"],
)
def test_time_limit_follows_the_worker_precedence(message_limits, task_time_limit, app_time_limit, expected):
    app = Celery("limits")
    app.conf.task_time_limit = app_time_limit
    task = app.task(name="limits.read", time_limit=task_time_limit)(_noop)
    task.push_request(timelimit=message_limits)

    with patch("abstract_block_dumper._internal.services.utils.current_task", task):
        assert get_current_time_limit() == expected


def test_time_limit_outside_a_celery_task_is_none():
    assert get_current_time_limit() is None


@pytest.fixture
def closed_ports() -> tuple[int, int]:
    """Two local ports nothing listens on, so a connection to either is refused at once."""
    sockets = [socket.socket(), socket.socket()]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    ports = tuple(sock.getsockname()[1] for sock in sockets)
    for sock in sockets:
        sock.close()
    return ports


def test_client_moves_on_to_the_fallback_endpoint_when_the_network_is_unreachable(closed_ports):
    primary_port, fallback_port = closed_ports
    client = get_bittensor_client(f"ws://127.0.0.1:{primary_port}", [f"ws://127.0.0.1:{fallback_port}"])

    with pytest.raises(RpcConnectionError, match=f"'127.0.0.1', {fallback_port}"):
        client.block


def test_client_without_fallback_endpoints_stays_on_the_network(closed_ports):
    primary_port, _ = closed_ports
    client = get_bittensor_client(f"ws://127.0.0.1:{primary_port}", [])

    with pytest.raises(RpcConnectionError, match=f"'127.0.0.1', {primary_port}"):
        client.block
