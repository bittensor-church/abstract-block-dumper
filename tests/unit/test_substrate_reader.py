import time

import bittensor
import pytest

from abstract_block_dumper.v1.endpoints import (
    BlockNotOnEndpointError,
    EndpointFaultError,
    EndpointPool,
    SubstrateReader,
)
from tests.fake_chain import FakeChain, FakeChainClient

MAIN = "wss://main.example:443"
BACKUP = "wss://backup.example:443"
SECOND_BACKUP = "wss://second-backup.example:443"


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def chain() -> FakeChain:
    return FakeChain(head=1000)


def _reader(
    chain: FakeChain, clock: Clock, urls: list[str], *, timeout: float = 0.3
) -> SubstrateReader[FakeChainClient]:
    pool = EndpointPool("chain", urls, monotonic=clock)
    return SubstrateReader(pool, timeout=timeout, client_factory=chain.client, monotonic=clock, sleep=clock.sleep)


async def _head(client: FakeChainClient) -> int:
    return await client.block()


async def _block_995(client: FakeChainClient) -> str:
    return await client.block_hash(995)


def _wait_for_closes(chain: FakeChain, count: int) -> list[str]:
    """Sessions close their clients in the background."""
    deadline = time.monotonic() + 5
    while len(chain.closed) < count and time.monotonic() < deadline:
        time.sleep(0.01)
    return chain.closed


def test_a_read_goes_on_to_the_backup_when_the_main_endpoint_cannot_be_reached(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])

    assert reader.read(_head) == 1000
    assert chain.connections == [MAIN, BACKUP]
    assert chain.reads == [BACKUP]


def test_reads_stay_on_the_backup_until_the_main_cooldown_ends_then_return(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    reader.read(_head)
    chain.unreachable.clear()

    clock.now = 59.0
    reader.read(_head)
    clock.now = 60.0
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP, MAIN]
    assert chain.reads == [BACKUP, BACKUP, MAIN]


def test_a_failed_return_to_the_main_endpoint_reuses_the_open_backup_connection(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    reader.read(_head)

    clock.now = 60.0
    assert reader.read(_head) == 1000
    clock.now = 179.0
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP, MAIN]
    assert chain.reads == [BACKUP, BACKUP, BACKUP]


def test_a_backup_connection_closes_after_five_idle_minutes(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    reader.read(_head)
    chain.unreachable.clear()

    clock.now = 60.0
    reader.read(_head)
    assert _wait_for_closes(chain, 1) == [MAIN]
    clock.now = 300.0
    reader.read(_head)

    assert _wait_for_closes(chain, 2) == [MAIN, BACKUP]
    assert chain.reads == [BACKUP, MAIN, MAIN]


def test_a_silent_endpoint_fails_the_read_at_the_deadline_and_the_next_read_skips_it(chain, clock):
    chain.silent.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)

    started = time.monotonic()
    with pytest.raises(TimeoutError, match=r"Chain endpoint main \(wss://main.example:443\) of pool 'chain'"):
        reader.read(_head)
    elapsed = time.monotonic() - started

    assert 0.25 < elapsed < 2
    assert reader.read(_head) == 1000
    assert chain.reads == [BACKUP]


def test_when_every_endpoint_fails_the_read_raises_the_last_error_after_trying_each_once(chain, clock):
    chain.unreachable.update({MAIN, BACKUP, SECOND_BACKUP})
    reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP])

    with pytest.raises(bittensor.RpcConnectionError, match="connection to wss://second-backup.example:443 refused"):
        reader.read(_head)

    assert chain.connections == [MAIN, BACKUP, SECOND_BACKUP]


def test_when_every_endpoint_is_down_the_next_read_starts_with_the_first_to_recover(chain, clock):
    chain.unreachable.update({MAIN, BACKUP})
    reader = _reader(chain, clock, [MAIN, BACKUP])
    with pytest.raises(bittensor.RpcConnectionError):
        reader.read(_head)
    chain.unreachable.clear()

    clock.now = 30.0
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP, MAIN]


def test_a_refusing_endpoint_is_reconnected_only_after_its_retry_after(chain, clock):
    chain.refusing[MAIN] = "7"
    reader = _reader(chain, clock, [MAIN])
    with pytest.raises(bittensor.RpcPolicyError):
        reader.read(_head)
    del chain.refusing[MAIN]

    clock.now = 2.0
    assert reader.read(_head) == 1000

    assert clock.sleeps == [5.0]
    assert chain.connections == [MAIN, MAIN]


def test_a_refusal_moves_the_same_read_to_the_backup_without_waiting(chain, clock):
    chain.refusing[MAIN] = "7"
    reader = _reader(chain, clock, [MAIN, BACKUP])

    assert reader.read(_head) == 1000
    assert clock.sleeps == []
    assert chain.reads == [BACKUP]


def test_an_error_the_endpoint_answered_with_fails_no_endpoint_and_keeps_the_connection(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])

    async def discarded_state(client: FakeChainClient) -> int:
        raise bittensor.ChainError("State discarded for 0xabc")

    with pytest.raises(bittensor.ChainError, match="State discarded"):
        reader.read(discarded_state)
    reader.read(_head)

    assert chain.connections == [MAIN]
    assert chain.reads == [MAIN]


def test_a_read_that_fails_on_its_own_fails_no_endpoint_and_drops_the_connection(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])

    async def undecodable(client: FakeChainClient) -> int:
        raise ValueError("unexpected storage layout")

    with pytest.raises(ValueError, match="unexpected storage layout"):
        reader.read(undecodable)
    reader.read(_head)

    assert chain.connections == [MAIN, MAIN]
    assert chain.reads == [MAIN]


def test_a_reconnect_rejected_at_the_handshake_fails_the_endpoint_and_moves_the_read_on(chain, clock):
    chain.rejecting_reconnects.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])

    assert reader.read(_head) == 1000
    clock.now = 30.0
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP]
    assert chain.reads == [BACKUP, BACKUP]


def test_an_endpoint_without_the_block_passes_the_read_on_and_stays_first(chain, clock):
    chain.heads[MAIN] = 990
    reader = _reader(chain, clock, [MAIN, BACKUP])

    assert reader.read(_block_995) == "0x3e3"
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP]
    assert chain.reads == [MAIN, BACKUP, MAIN]


def test_a_read_that_reports_a_missing_block_passes_the_read_on(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])

    async def header(client: FakeChainClient) -> int:
        if client.url == MAIN:
            raise BlockNotOnEndpointError("block 995 has no header on this endpoint")
        return await client.block()

    assert reader.read(header) == 1000
    assert chain.reads == [BACKUP]


def test_when_no_endpoint_has_the_block_the_read_raises_the_last_answer_and_keeps_the_connections(chain, clock):
    chain.heads.update({MAIN: 990, BACKUP: 992})
    reader = _reader(chain, clock, [MAIN, BACKUP])

    with pytest.raises(bittensor.ChainError, match="no block at height 995"):
        reader.read(_block_995)
    reader.read(_head)

    assert chain.connections == [MAIN, BACKUP]
    assert chain.reads == [MAIN, BACKUP, MAIN]


def test_an_endpoint_left_with_the_end_of_the_read_time_is_not_failed_for_running_out_of_it(chain, clock):
    chain.unreachable.add(MAIN)
    chain.silent.add(BACKUP)

    def client(url: str) -> FakeChainClient:
        if url == MAIN:
            clock.now += 0.25  # The main endpoint takes most of the 0.3 s read to fail.
        return chain.client(url)

    pool = EndpointPool("chain", [MAIN, BACKUP], monotonic=clock)
    reader = SubstrateReader(pool, timeout=0.3, client_factory=client, monotonic=clock, sleep=clock.sleep)
    left = r"backup-1 .* did not finish the read in the 0\.\d s left of the read's 0\.3 s"
    with pytest.raises(TimeoutError, match=left):
        reader.read(_head)
    chain.silent.clear()

    assert [endpoint.role for endpoint in pool.attempt_order()] == ["backup-1", "main"]
    assert reader.read(_head) == 1000
    assert chain.reads == [BACKUP]


def test_a_read_that_reports_an_endpoint_fault_fails_the_endpoint_and_moves_the_read_on(chain, clock):
    chain.erring.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])

    async def head(client: FakeChainClient) -> int:
        try:
            return await client.block()
        except bittensor.ChainError as error:
            raise EndpointFaultError(str(error)) from error

    assert reader.read(head) == 1000
    clock.now = 30.0
    reader.read(head)

    assert chain.connections == [MAIN, BACKUP]
    assert [endpoint.role for endpoint in reader.pool.attempt_order()] == ["backup-1", "main"]
    assert _wait_for_closes(chain, 1) == [MAIN]
