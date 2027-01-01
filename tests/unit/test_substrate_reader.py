import concurrent.futures
import time

import bittensor
import pytest
import structlog

from abstract_block_dumper.v1.endpoints import (
    BlockNotOnEndpointError,
    EndpointFailure,
    EndpointFaultError,
    EndpointPool,
    HeadWatch,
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
    return SubstrateReader(
        pool,
        timeout=timeout,
        client_factory=chain.client,
        monotonic=clock,
        sleep=clock.sleep,
        chain_identity=lambda client: client.genesis_hash(),
    )


async def _head(client: FakeChainClient) -> int:
    return await client.block()


async def _finalized_head(client: FakeChainClient) -> int:
    return await client.finalized_block()


async def _block_995(client: FakeChainClient) -> str:
    return await client.block_hash(995)


def _roles(reader: SubstrateReader[FakeChainClient], watch: HeadWatch | None = None) -> list[str]:
    extra = watch.cooldowns() if watch is not None else None
    return [endpoint.role for endpoint in reader.pool.attempt_order(extra_cooldowns=extra)]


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


def test_a_head_read_asks_only_the_endpoint_that_answers_while_its_head_rises(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    heads = []
    for second in range(0, 600, 5):
        clock.now = float(second)
        chain.head = 1000 + second // 12
        heads.append(reader.read_head(_head, watch))

    assert heads == [1000 + second // 12 for second in range(0, 600, 5)]
    assert chain.connections == [MAIN]
    assert chain.reads == [MAIN] * 120


def test_a_backup_that_answers_a_higher_head_takes_no_reads_from_an_endpoint_whose_head_rises(chain, clock):
    chain.heads[BACKUP] = 2_000_000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    heads = []
    for second in range(0, 600, 5):
        clock.now = float(second)
        chain.head = 1000 + second // 12
        heads.append(reader.read_head(_head, watch))

    assert heads == [1000 + second // 12 for second in range(0, 600, 5)]
    assert chain.connections == [MAIN]
    assert chain.reads == [MAIN] * 120
    assert _roles(reader, watch) == ["main", "backup-1"]


def test_an_endpoint_whose_head_stands_still_is_skipped_once_a_backup_is_ahead(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1011
    clock.now = 35.9
    assert reader.read_head(_head, watch) == 1000
    assert chain.reads == [MAIN, MAIN]
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1011

    assert chain.reads == [MAIN, MAIN, MAIN, BACKUP]
    assert _roles(reader, watch) == ["backup-1", "main"]
    clock.now = 41.0
    assert reader.read_head(_head, watch) == 1011
    assert chain.reads == [MAIN, MAIN, MAIN, BACKUP, BACKUP]


def test_an_endpoint_ten_blocks_below_a_backup_is_not_behind_by_default(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1010
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1000

    assert chain.reads == [MAIN, MAIN, BACKUP]
    assert _roles(reader, watch) == ["main", "backup-1"]


def test_a_custom_two_block_lag_threshold_skips_at_three_blocks_behind(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch(max_lag_blocks=2)
    reader.read_head(_head, watch)

    chain.head = 1002
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1000
    assert _roles(reader, watch) == ["main", "backup-1"]

    chain.head = 1003
    clock.now = 66.0
    assert reader.read_head(_head, watch) == 1003
    assert _roles(reader, watch) == ["backup-1", "main"]
    assert chain.reads == [MAIN, MAIN, BACKUP, MAIN, BACKUP]


def test_a_chain_that_has_stopped_skips_no_endpoint_and_compares_every_thirty_seconds(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    heads = []
    for second in range(0, 300, 5):
        clock.now = float(second)
        heads.append(reader.read_head(_head, watch))

    assert heads == [1000] * 60
    assert _roles(reader, watch) == ["main", "backup-1"]
    assert chain.reads.count(MAIN) == 60
    # The head stands still from 0 s, so comparisons run at 40 s, 70 s, ... 280 s.
    assert chain.reads.count(BACKUP) == 9


def test_a_stopped_chain_that_starts_again_on_a_backup_first_moves_the_reads_there(chain, clock):
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch(max_lag_blocks=2)
    for second in range(0, 3600, 5):
        clock.now = float(second)
        reader.read_head(_head, watch)
    assert _roles(reader, watch) == ["main", "backup-1"]

    chain.heads[MAIN] = 1000
    heads = []
    for second in range(3600, 3720, 5):
        clock.now = float(second)
        chain.head = 1000 + (second - 3600) // 12
        heads.append(reader.read_head(_head, watch))

    # The backup is three blocks ahead from 3636 s; the next comparison is due at 3640 s.
    assert heads[:8] == [1000] * 8
    assert heads[8:] == [1000 + (second - 3600) // 12 for second in range(3640, 3720, 5)]
    assert _roles(reader, watch) == ["backup-1", "main"]


def test_an_endpoint_that_comes_back_from_a_failure_behind_is_skipped_again(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    assert reader.read_head(_head, watch) == 1000
    chain.unreachable.clear()
    chain.heads[MAIN] = 990

    chain.head = 1002
    clock.now = 30.0
    assert reader.read_head(_head, watch) == 1002
    chain.head = 1005
    clock.now = 60.0
    assert reader.read_head(_head, watch) == 1005

    assert chain.reads == [BACKUP, BACKUP, MAIN, BACKUP]
    # A failure and then a head behind are two failures in a row: the second cooldown is 2 minutes.
    clock.now = 179.9
    assert _roles(reader, watch) == ["backup-1", "main"]
    clock.now = 180.0
    assert _roles(reader, watch) == ["main", "backup-1"]


def test_an_endpoint_that_comes_back_behind_is_skipped_even_while_its_head_rises(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)
    chain.unreachable.clear()

    returned = []
    asked_main_at = []
    for second in range(5, 1200, 5):
        clock.now = float(second)
        chain.head = 1000 + second // 12
        chain.heads[MAIN] = 900 + second // 12
        reads = len(chain.reads)
        returned.append(reader.read_head(_head, watch))
        if MAIN in chain.reads[reads:]:
            asked_main_at.append(second)

    assert returned == [1000 + second // 12 for second in range(5, 1200, 5)]
    # The main endpoint was asked at the end of each cooldown: 1, 2, 4 and 8 minutes.
    assert asked_main_at == [60, 180, 420, 900]


def test_an_endpoint_that_caught_up_serves_reads_again_after_its_cooldown(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)
    chain.head = 1011
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1011
    del chain.heads[MAIN]

    chain.head = 1015
    clock.now = 95.0
    assert reader.read_head(_head, watch) == 1015
    clock.now = 96.0
    assert reader.read_head(_head, watch) == 1015

    assert chain.reads == [MAIN, MAIN, BACKUP, BACKUP, MAIN]
    assert _roles(reader, watch) == ["main", "backup-1"]


def test_an_endpoint_that_stays_behind_is_asked_at_the_end_of_each_doubled_cooldown(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    asked_main_at = []
    for second in range(0, 2400, 4):
        clock.now = float(second)
        chain.head = 1000 + second // 12
        reads = len(chain.reads)
        reader.read_head(_head, watch)
        if MAIN in chain.reads[reads:]:
            asked_main_at.append(second)

    # Skipped at 132 s, when the backup is 11 blocks ahead; then cooldowns of 1, 2, 4, 8, 10 and 10 minutes.
    assert asked_main_at[:34] == list(range(0, 136, 4))
    assert asked_main_at[34:] == [192, 312, 552, 1032, 1632, 2232]


def test_backups_that_are_behind_too_are_skipped_with_the_main_endpoint(chain, clock):
    chain.heads.update({MAIN: 1000, BACKUP: 1000})
    reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1100
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1100

    # Concurrent comparison reads both backups; order between them depends on thread scheduling.
    assert chain.reads[:2] == [MAIN, MAIN]
    assert set(chain.reads[2:]) == {BACKUP, SECOND_BACKUP}
    assert len(chain.reads[2:]) == 2
    assert _roles(reader, watch) == ["backup-2", "main", "backup-1"]


def test_a_head_read_returns_the_head_of_the_first_endpoint_that_is_not_behind(chain, clock):
    chain.heads.update({MAIN: 1000, BACKUP: 1009})
    reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP])
    watch = HeadWatch(max_lag_blocks=2)
    reader.read_head(_head, watch)

    chain.head = 1010
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1009

    assert _roles(reader, watch) == ["backup-1", "backup-2", "main"]
    clock.now = 37.0
    assert reader.read_head(_head, watch) == 1009
    assert chain.reads[-1] == BACKUP


def test_a_backup_that_fails_the_comparison_fails_alone(chain, clock):
    chain.heads[MAIN] = 1000
    chain.unreachable.add(BACKUP)
    reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP])
    watch = HeadWatch()
    reader.read_head(_head, watch)

    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1000

    assert chain.connections[0] == MAIN
    assert set(chain.connections[1:]) == {BACKUP, SECOND_BACKUP}
    assert len(chain.connections[1:]) == 2
    assert _roles(reader, watch) == ["main", "backup-2", "backup-1"]


def test_a_silent_backup_holds_a_comparison_only_until_the_deadline(chain, clock):
    chain.heads[MAIN] = 1000
    chain.silent.add(BACKUP)
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    clock.now = 36.0
    started = time.monotonic()
    assert reader.read_head(_head, watch) == 1000
    elapsed = time.monotonic() - started

    assert 0.25 < elapsed < 2
    assert _roles(reader, watch) == ["main", "backup-1"]
    clock.now = 37.0
    assert reader.read_head(_head, watch) == 1000
    assert chain.connections == [MAIN, BACKUP]


def test_a_silent_backup_does_not_starve_a_healthy_backup_during_concurrent_comparison(chain, clock):
    chain.heads[MAIN] = 1000
    chain.silent.add(BACKUP)
    reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP], timeout=0.3)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1050
    clock.now = 36.0
    started = time.monotonic()
    assert reader.read_head(_head, watch) == 1050
    elapsed = time.monotonic() - started

    assert 0.25 < elapsed < 2
    assert reader.pool.consecutive_failures(reader.pool.endpoints[1]) == 1
    assert _roles(reader, watch) == ["backup-2", "main", "backup-1"]
    assert chain.reads == [MAIN, MAIN, SECOND_BACKUP]


def test_a_refusal_delayed_unconnected_backup_is_skipped_during_comparison_without_sleeping(chain, clock):
    chain.heads[MAIN] = 1000
    pool = EndpointPool("chain", [MAIN, BACKUP, SECOND_BACKUP], first_cooldown=0.5, max_cooldown=1.0, monotonic=clock)
    reader = SubstrateReader(pool, timeout=0.3, client_factory=chain.client, monotonic=clock, sleep=clock.sleep)
    watch = HeadWatch(stall_seconds=1.0, first_cooldown=0.5, max_cooldown=1.0)
    reader.read_head(_head, watch)

    # Refusal with retry_after="5" and max_cooldown=1.0 caps cooldown_until at 1.0 while connect_not_before is 5.0.
    backup = pool.endpoints[1]
    pool.failed(backup, EndpointFailure.REFUSED, retry_after="5")

    chain.head = 1050
    clock.now = 1.5
    assert [endpoint.role for endpoint in pool.ready_endpoints()] == ["main", "backup-1", "backup-2"]
    assert pool.connect_delay(backup) == 3.5

    assert reader.read_head(_head, watch) == 1050
    assert clock.sleeps == []
    assert BACKUP not in chain.connections
    assert chain.reads == [MAIN, MAIN, SECOND_BACKUP]


def test_anti_time_skew_rereads_primary_when_clock_advanced_during_comparison(chain, clock):
    chain.heads[MAIN] = 1000

    def on_read(url: str) -> None:
        if url == BACKUP:
            # While backup answers, time advances and main catches up with the chain tip.
            clock.now += 0.1
            chain.heads[MAIN] = 1015

    chain.on_read = on_read
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1015
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1015

    assert watch.lag_state(reader.pool.endpoints[0]) == (0, float("-inf"))
    assert watch.lag_state(reader.pool.endpoints[1]) == (0, float("-inf"))
    assert _roles(reader, watch) == ["main", "backup-1"]
    assert chain.reads == [MAIN, MAIN, BACKUP, MAIN]


def test_reverse_time_skew_during_primary_reread_does_not_mark_healthy_backup_behind(chain, clock):
    chain.heads[MAIN] = 1000

    def on_read(url: str) -> None:
        if url == BACKUP:
            clock.now += 0.1
            chain.heads[MAIN] = 1030

    chain.on_read = on_read
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1015
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1030

    main, backup = reader.pool.endpoints
    assert watch.lag_state(main) == (0, float("-inf"))
    assert watch.lag_state(backup) == (0, float("-inf"))
    assert _roles(reader, watch) == ["main", "backup-1"]
    assert chain.reads == [MAIN, MAIN, BACKUP, MAIN]


def test_failed_primary_reread_records_backup_success_and_logs_switch(chain, clock):
    chain.heads[MAIN] = 1000

    def on_read(url: str) -> None:
        if url == BACKUP:
            clock.now += 0.1
            chain.rejecting_reconnects.add(MAIN)

    chain.on_read = on_read
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    chain.head = 1050
    clock.now = 36.0
    with structlog.testing.capture_logs() as logs:
        assert reader.read_head(_head, watch) == 1050

    assert reader.pool.consecutive_failures(reader.pool.endpoints[0]) == 1
    assert reader.pool.consecutive_failures(reader.pool.endpoints[1]) == 0
    assert _roles(reader, watch) == ["backup-1", "main"]
    assert any(
        entry.get("event") == "Chain reads moved to another endpoint" and entry.get("endpoint") == "backup-1"
        for entry in logs
    )


def test_failed_comparison_preserves_primary_failure_streak(chain, clock):
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()
    # First read fails MAIN (streak=1) and serves from BACKUP.
    assert reader.read_head(_head, watch) == 1000
    main, _ = reader.pool.endpoints
    assert reader.pool.consecutive_failures(main) == 1

    # MAIN recovers behind the returned head while the already-open BACKUP session rejects reads.
    chain.unreachable.clear()
    chain.rejecting_reconnects.add(BACKUP)
    chain.heads[MAIN] = 980
    clock.now = 60.0
    assert reader.read_head(_head, watch) == 980
    # Because no other endpoint answered, `pool.succeeded(main)` was NOT called.
    assert reader.pool.consecutive_failures(main) == 1


def test_lagging_main_during_active_compare_interval_keeps_failure_streak(chain, clock):
    chain.heads[MAIN] = 1000
    pool = EndpointPool("chain", [MAIN, BACKUP], first_cooldown=10.0, monotonic=clock)
    reader = SubstrateReader(
        pool,
        timeout=0.3,
        client_factory=chain.client,
        monotonic=clock,
        sleep=clock.sleep,
        chain_identity=lambda client: client.genesis_hash(),
    )
    watch = HeadWatch(first_cooldown=10.0, compare_interval=30.0)
    main, _ = pool.endpoints

    assert reader.read_head(_head, watch) == 1000
    chain.head = 1050
    clock.now = 36.0
    assert reader.read_head(_head, watch) == 1050
    assert watch.lag_state(main) == (1, 46.0)

    # Simulate a transport failure whose cooldown ends while compare_interval (until 66 s) is still active.
    clock.now = 46.0
    pool.failed(main, EndpointFailure.CONNECTION)
    assert pool.consecutive_failures(main) == 1

    clock.now = 56.0
    assert reader.read_head(_head, watch) == 1000
    assert pool.consecutive_failures(main) == 1


def test_independent_watches_and_non_head_read_share_one_reader(chain, clock):
    chain.head = 1000
    chain.finalized_head = 998
    chain.finalized_heads[MAIN] = 998

    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    latest_watch = HeadWatch()
    finalized_watch = HeadWatch()
    main, _ = reader.pool.endpoints

    assert reader.read_head(_head, latest_watch) == 1000
    assert reader.read_head(_finalized_head, finalized_watch) == 998

    clock.now = 36.0
    chain.head = 1020
    chain.finalized_head = 1018
    # Finalized detects main lagging and skips main on finalized_watch only.
    assert reader.read_head(_finalized_head, finalized_watch) == 1018
    assert finalized_watch.lag_state(main) == (1, 96.0)
    assert latest_watch.lag_state(main) == (0, float("-inf"))

    # Latest and non-head read() still use main and do NOT clear finalized_watch's lag cooldown.
    assert reader.read_head(_head, latest_watch) == 1020
    assert reader.read(_block_995) == "0x3e3"
    assert finalized_watch.lag_state(main) == (1, 96.0)
    assert _roles(reader, finalized_watch) == ["backup-1", "main"]
    assert _roles(reader, latest_watch) == ["main", "backup-1"]


def test_an_endpoint_that_answers_the_chain_identity_check_with_an_error_fails_and_moves_the_read_on(chain, clock):
    chain.erring_genesis.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])

    with structlog.testing.capture_logs() as logs:
        assert reader.read(_head) == 1000

    assert chain.reads == [BACKUP]
    assert [(entry["endpoint"], entry["failure"]) for entry in logs if "failure" in entry] == [("main", "error_answer")]
    assert _roles(reader) == ["backup-1", "main"]
    assert _wait_for_closes(chain, 1) == [MAIN]


class _SdkClientWithoutSubstrate(bittensor.Client):
    """The SDK's client as a release that renamed its private `_substrate` would build it, served by a `FakeChain`."""

    def __init__(self, chain: FakeChain, url: str) -> None:
        self._endpoint = chain.client(url)

    async def connect(self) -> bittensor.Client:
        await self._endpoint.connect()
        return self

    async def close(self) -> None:
        await self._endpoint.close()

    async def block(self) -> int:
        return await self._endpoint.block()


async def _sdk_head(client: bittensor.Client) -> int:
    return await client.block()


def test_a_read_skips_the_chain_identity_check_when_the_sdk_client_gives_no_way_to_read_the_genesis_hash(chain, clock):
    pool = EndpointPool("chain", [MAIN], monotonic=clock)
    reader = SubstrateReader(
        pool,
        timeout=0.3,
        client_factory=lambda url: _SdkClientWithoutSubstrate(chain, url),
        monotonic=clock,
        sleep=clock.sleep,
    )

    with structlog.testing.capture_logs() as logs:
        assert reader.read(_sdk_head) == 1000
        assert reader.read(_sdk_head) == 1000

    assert chain.connections == [MAIN]
    assert chain.reads == [MAIN, MAIN]
    # One connection, checked once: the warning is not repeated by the second read.
    assert [(entry["log_level"], entry["event"]) for entry in logs] == [
        ("warning", "Chain identity check skipped: this bittensor SDK gives no way to read the genesis hash")
    ]


def test_wrong_genesis_hash_backup_is_rejected_when_main_is_healthy(chain, clock):
    chain.genesis_hash = "0xaaa"
    chain.genesis_hashes[BACKUP] = "0xbbb"
    chain.heads[MAIN] = 1000
    chain.head = 5000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    assert reader.read_head(_head, watch) == 1000
    clock.now = 36.0
    with structlog.testing.capture_logs() as logs:
        assert reader.read_head(_head, watch) == 1000

    assert watch.lag_state(reader.pool.endpoints[0]) == (0, float("-inf"))
    assert reader.pool.consecutive_failures(reader.pool.endpoints[1]) == 1
    assert _roles(reader, watch) == ["main", "backup-1"]
    assert any(entry.get("failure") == "error_answer" and entry.get("endpoint") == "backup-1" for entry in logs)


def test_wrong_genesis_hash_backup_is_replaced_once_main_connects(chain, clock):
    chain.genesis_hash = "0xaaa"
    chain.genesis_hashes[BACKUP] = "0xbbb"
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])

    # Startup with main down: backup sets provisional chain id.
    assert reader.read(_head) == 1000

    # Main recovers and replaces the expected chain id with 0xaaa.
    chain.unreachable.clear()
    clock.now = 60.0
    assert reader.read(_head) == 1000

    # Main fails its open session: now backup's session must re-verify and fails with EndpointFaultError.
    chain.rejecting_reconnects.add(MAIN)
    clock.now = 61.0
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(EndpointFaultError, match="serves chain '0xbbb', expected '0xaaa'"),
    ):
        reader.read(_head)
    assert reader.pool.consecutive_failures(reader.pool.endpoints[1]) == 1
    assert any(entry.get("failure") == "error_answer" and entry.get("endpoint") == "backup-1" for entry in logs)


def test_provisional_wrong_chain_backup_evicted_when_main_connects_during_comparison(chain, clock):
    chain.genesis_hash = "0xaaa"
    chain.genesis_hashes[BACKUP] = "0xbbb"
    chain.heads[MAIN] = 1000
    chain.heads[BACKUP] = 5000
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    # Startup at t=0: main fails (cooldown until 60 s); wrong-chain backup sets provisional 0xbbb and head 5000.
    assert reader.read_head(_head, watch) == 5000

    # At t=59.9, backup answers the stalled read; while it answers, clock crosses 60.0 so main becomes ready
    # for the concurrent comparison in the same read_head call.
    def on_read(url: str) -> None:
        if url == BACKUP and clock.now == 59.9:
            chain.unreachable.clear()
            clock.now = 60.0

    chain.on_read = on_read
    clock.now = 59.9
    assert reader.read_head(_head, watch) == 1000

    main, _ = reader.pool.endpoints
    assert watch.lag_state(main) == (0, float("-inf"))
    assert _roles(reader, watch) == ["main", "backup-1"]
    # Watch was reset instead of staying trapped at backup's 5000 head.
    chain.on_read = None
    reads_before = len(chain.reads)
    clock.now = 61.0
    chain.heads[MAIN] = 1001
    assert reader.read_head(_head, watch) == 1001
    assert chain.reads[reads_before:] == [MAIN]


def test_main_recovering_with_real_genesis_hash_via_read_head_resets_watch(chain, clock):
    chain.genesis_hash = "0xaaa"
    chain.genesis_hashes[BACKUP] = "0xbbb"
    chain.heads[MAIN] = 1000
    chain.heads[BACKUP] = 5000
    chain.unreachable.add(MAIN)
    reader = _reader(chain, clock, [MAIN, BACKUP])
    watch = HeadWatch()

    assert reader.read_head(_head, watch) == 5000
    chain.unreachable.clear()
    clock.now = 60.0
    assert reader.read_head(_head, watch) == 1000

    clock.now = 61.0
    reads_before = len(chain.reads)
    chain.heads[MAIN] = 1001
    assert reader.read_head(_head, watch) == 1001
    assert chain.reads[reads_before:] == [MAIN]
    assert watch.lag_state(reader.pool.endpoints[0]) == (0, float("-inf"))


def test_keyboard_interrupt_during_comparison_cancels_and_drops_in_flight_sessions(chain, clock, monkeypatch):
    chain.heads[MAIN] = 1000
    chain.silent.add(BACKUP)
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=5.0)
    watch = HeadWatch()
    reader.read_head(_head, watch)

    real_wait = concurrent.futures.wait
    calls = 0

    def interrupt_wait(fs, timeout=None):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise KeyboardInterrupt
        return real_wait(fs, timeout=timeout)

    monkeypatch.setattr(concurrent.futures, "wait", interrupt_wait)
    clock.now = 36.0
    with pytest.raises(KeyboardInterrupt):
        reader.read_head(_head, watch)

    assert calls == 2
    assert _wait_for_closes(chain, 1) == [BACKUP]
    assert reader.pool.consecutive_failures(reader.pool.endpoints[1]) == 0


def test_reorg_healing_only_lowers_high_water_mark_when_comparison_is_complete(chain, clock):
    # Incomplete comparison (backup-2 unreachable) keeps the old 2000 high-water mark.
    chain.head = 2000
    chain.unreachable.add(SECOND_BACKUP)
    incomplete_reader = _reader(chain, clock, [MAIN, BACKUP, SECOND_BACKUP])
    incomplete_watch = HeadWatch()
    assert incomplete_reader.read_head(_head, incomplete_watch) == 2000

    chain.head = 500
    clock.now = 36.0
    assert incomplete_reader.read_head(_head, incomplete_watch) == 500
    clock.now = 66.0
    chain.head = 501
    reads_before = len(chain.reads)
    assert incomplete_reader.read_head(_head, incomplete_watch) == 501
    # Still lagging against 2000, so backup is queried again.
    assert BACKUP in chain.reads[reads_before:]

    # Complete comparison (all endpoints answer) lowers the high-water mark to 500.
    chain.reads.clear()
    chain.head = 2000
    complete_reader = _reader(chain, clock, [MAIN, BACKUP])
    complete_watch = HeadWatch()
    assert complete_reader.read_head(_head, complete_watch) == 2000

    chain.head = 500
    clock.now = 102.0
    assert complete_reader.read_head(_head, complete_watch) == 500
    clock.now = 132.0
    chain.head = 501
    reads_before = len(chain.reads)
    assert complete_reader.read_head(_head, complete_watch) == 501
    # High-water mark dropped to 500, so main serves 501 directly without comparing.
    assert chain.reads[reads_before:] == [MAIN]


def test_a_slow_endpoint_that_is_behind_leaves_the_comparison_its_own_time(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP], timeout=0.3)
    watch = HeadWatch()

    async def head(client: FakeChainClient) -> int:
        answer = await client.block()
        if client.url == MAIN:
            clock.now += 0.31  # The main endpoint takes more than the whole 0.3 s of the read to answer.
        return answer

    reader.read_head(head, watch)
    chain.head = 1100
    clock.now = 36.0
    assert reader.read_head(head, watch) == 1100

    assert _roles(reader, watch) == ["backup-1", "main"]


def test_a_head_that_stands_still_on_the_only_endpoint_is_returned(chain, clock):
    reader = _reader(chain, clock, [MAIN])
    watch = HeadWatch()

    for second in range(0, 120, 5):
        clock.now = float(second)
        assert reader.read_head(_head, watch) == 1000

    assert chain.connections == [MAIN]


def test_no_endpoint_is_compared_with_one_in_its_cooldown(chain, clock):
    chain.unreachable.add(BACKUP)
    reader = _reader(chain, clock, [BACKUP, MAIN])
    watch = HeadWatch()
    reader.read_head(_head, watch)
    chain.unreachable.clear()
    chain.heads[MAIN] = 1000
    chain.head = 1100

    clock.now = 40.0
    assert reader.read_head(_head, watch) == 1000
    assert chain.reads == [MAIN, MAIN]
    clock.now = 60.0
    assert reader.read_head(_head, watch) == 1100

    assert chain.reads == [MAIN, MAIN, BACKUP]


def test_a_read_that_is_no_head_read_never_compares_endpoints(chain, clock):
    chain.heads[MAIN] = 1000
    reader = _reader(chain, clock, [MAIN, BACKUP])
    chain.head = 1100

    for second in range(0, 120, 5):
        clock.now = float(second)
        assert reader.read(_head) == 1000

    assert chain.connections == [MAIN]
