from unittest.mock import MagicMock, patch

import pytest

from abstract_block_dumper._internal.providers.bittensor_client import BittensorConnectionClient
from abstract_block_dumper._internal.services.block_processor import block_processor_factory
from abstract_block_dumper._internal.services.scheduler import TaskScheduler
from abstract_block_dumper._internal.services.window_backfiller import WindowBackfiller
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.endpoints import EndpointPool, SubstrateReader
from tests.fake_chain import FakeChain

MAIN = "wss://main.example:443"
BACKUP = "wss://backup.example:443"
POLL_SECONDS = 5
BLOCK_SECONDS = 12


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def task_at_the_finalized_head_of_a_pool(block_number: int) -> int:
    return block_number


def _client(chain: FakeChain, clock: Clock, urls: list[str]) -> BittensorConnectionClient:
    pool = EndpointPool("scheduler", urls, monotonic=clock)
    reader = SubstrateReader(pool, timeout=1.0, client_factory=chain.client, monotonic=clock, sleep=clock.sleep)
    return BittensorConnectionClient(reader)


def _run_for(scheduler: TaskScheduler, chain: FakeChain, clock: Clock, seconds: int) -> None:
    """Poll every 5 s while the chain makes a block every 12 s and finalizes two blocks behind its head."""
    first_block, started = chain.head, clock.now

    def wait(_seconds: float) -> None:
        clock.now += POLL_SECONDS
        chain.head = first_block + int(clock.now - started) // BLOCK_SECONDS
        chain.finalized_head = chain.head - 2
        if clock.now - started >= seconds:
            raise KeyboardInterrupt

    with patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=wait):
        scheduler.start()


def _scheduler(client: BittensorConnectionClient, starting_block: int) -> TaskScheduler:
    block_processor = block_processor_factory()
    state_resolver = MagicMock()
    state_resolver.get_starting_block.return_value = starting_block
    return TaskScheduler(
        block_processor=block_processor,
        bittensor_client=client,
        state_resolver=state_resolver,
        poll_interval=POLL_SECONDS,
        window_backfiller=WindowBackfiller(block_processor.executor),
        lookback_enabled=False,
    )


def _processed_blocks() -> list[int]:
    return sorted(TaskAttempt.objects.values_list("block_number", flat=True))


@pytest.mark.django_db
def test_the_scheduler_follows_a_backup_while_the_main_endpoint_stands_still() -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain, clock = FakeChain(head=1000, finalized_head=998), Clock()
    chain.heads[MAIN] = 1000

    _run_for(_scheduler(_client(chain, clock, [MAIN, BACKUP]), starting_block=997), chain, clock, seconds=120)

    # The backup's finalized head is three blocks above the main endpoint's from 36 s, so from the poll at 40 s.
    assert _processed_blocks() == [998, 1001, 1002, 1003, 1004, 1005, 1006, 1007]
    # Nine polls up to 40 s, and one more at 100 s, when the first cooldown is over.
    assert chain.reads.count(MAIN) == 10


@pytest.mark.django_db
def test_the_scheduler_follows_a_backup_when_the_main_endpoint_comes_back_behind() -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain, clock = FakeChain(head=1000, finalized_head=998), Clock()
    client = _client(chain, clock, [MAIN, BACKUP])
    scheduler = _scheduler(client, starting_block=997)
    chain.unreachable.add(MAIN)
    _run_for(scheduler, chain, clock, seconds=30)
    chain.unreachable.clear()
    chain.heads[MAIN] = 995

    _run_for(scheduler, chain, clock, seconds=600)

    # Every finalized head was processed, up to the one of the last poll at 625 s.
    assert _processed_blocks() == list(range(998, 1050))
    # After its failure the main endpoint was asked at the end of each cooldown: 1, 2 and 4 minutes.
    assert chain.reads.count(MAIN) == 3


def test_the_latest_and_the_finalized_head_are_compared_on_their_own() -> None:
    chain, clock = FakeChain(head=1000, finalized_head=990), Clock()
    client = _client(chain, clock, [MAIN, BACKUP])

    for second in range(0, 300, POLL_SECONDS):
        clock.now = float(second)
        chain.head = 1000 + second // BLOCK_SECONDS
        chain.finalized_head = chain.head - 10
        assert client.get_block() == chain.head
        assert client.get_block(finalized=True) == chain.head - 10

    assert chain.connections == [MAIN]
