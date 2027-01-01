from unittest.mock import patch

import pytest
from celery import Celery
from django.test import override_settings
from freezegun import freeze_time

from abstract_block_dumper._internal.services.scheduler import TaskScheduler, task_scheduler_factory
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.dumper import BlockDumper
from tests.fake_chain import FakeChain

MAIN = "wss://main.example:443"
BACKUP = "wss://backup.example:443"
POLL_SECONDS = 5
BLOCK_SECONDS = 12


def task_at_the_finalized_head_of_a_pool(block_number: int) -> int:
    return block_number


def _run_for(
    scheduler: TaskScheduler, chain: FakeChain, frozen_time, seconds: int, *, advance_main: bool = False
) -> None:
    """Poll every 5 s while the chain makes a block every 12 s and finalizes two blocks behind its head."""
    first_block = chain.head
    main_start = chain.heads.get(MAIN)
    elapsed = 0

    def wait(_seconds: float) -> None:
        nonlocal elapsed
        elapsed += POLL_SECONDS
        frozen_time.tick(POLL_SECONDS)
        chain.head = first_block + elapsed // BLOCK_SECONDS
        chain.finalized_head = chain.head - 2
        if advance_main and main_start is not None:
            chain.heads[MAIN] = main_start + elapsed // BLOCK_SECONDS
        if elapsed >= seconds:
            raise KeyboardInterrupt

    with patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=wait):
        scheduler.start()


def _processed_blocks() -> list[int]:
    return sorted(TaskAttempt.objects.values_list("block_number", flat=True))


@pytest.mark.django_db
def test_the_scheduler_follows_a_backup_while_the_main_endpoint_stands_still(chain) -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain.head = 1000
    chain.finalized_head = 998
    chain.heads[MAIN] = 1000

    with (
        freeze_time("2026-01-01 00:00:00") as frozen_time,
        override_settings(
            BITTENSOR_NETWORK=MAIN,
            BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
            BLOCK_DUMPER_START_FROM_BLOCK=997,
            BLOCK_DUMPER_POLL_INTERVAL=POLL_SECONDS,
            BLOCK_DUMPER_LOOKBACK_ENABLED=False,
        ),
    ):
        scheduler = task_scheduler_factory()
        _run_for(scheduler, chain, frozen_time, seconds=200)

    # With default 10-block lag limit, comparisons run at 40, 70, 100, 130 (diff=10, ok) and 160 (diff=13, behind).
    assert _processed_blocks() == [998, 1011, 1012, 1013, 1014]
    # 33 polls from 0 s through 160 s; the first 60 s cooldown does not end until 220 s.
    assert chain.reads.count(MAIN) == 33


@pytest.mark.django_db
def test_the_scheduler_follows_a_backup_when_the_main_endpoint_comes_back_behind(chain) -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain.head = 1000
    chain.finalized_head = 998

    with (
        freeze_time("2026-01-01 00:00:00") as frozen_time,
        override_settings(
            BITTENSOR_NETWORK=MAIN,
            BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
            BLOCK_DUMPER_START_FROM_BLOCK=997,
            BLOCK_DUMPER_POLL_INTERVAL=POLL_SECONDS,
            BLOCK_DUMPER_LOOKBACK_ENABLED=False,
        ),
    ):
        scheduler = task_scheduler_factory()
        chain.unreachable.add(MAIN)
        _run_for(scheduler, chain, frozen_time, seconds=30)
        chain.unreachable.clear()
        chain.heads[MAIN] = 990
        _run_for(scheduler, chain, frozen_time, seconds=600)

    # Every finalized head was processed up to the last poll at 620 s.
    assert _processed_blocks() == list(range(998, 1050))
    # After its failure, main was probed at the end of each cooldown: 60 s, 180 s and 420 s.
    assert chain.reads.count(MAIN) == 3


@pytest.mark.django_db
def test_startup_seeds_head_watch_from_persisted_cursor_and_skips_rising_lagging_main(chain) -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    executable_path = (
        f"{task_at_the_finalized_head_of_a_pool.__module__}.{task_at_the_finalized_head_of_a_pool.__name__}"
    )
    TaskAttempt.objects.create(
        block_number=1050,
        executable_path=executable_path,
        args_json="{}",
        status=TaskAttempt.Status.SUCCESS,
        celery_task_id="seed-task-id",
    )
    chain.head = 1055
    chain.finalized_head = 1053
    chain.heads[MAIN] = 1000

    with (
        freeze_time("2026-01-01 00:00:00") as frozen_time,
        override_settings(
            BITTENSOR_NETWORK=MAIN,
            BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
            BLOCK_DUMPER_START_FROM_BLOCK=None,
            BLOCK_DUMPER_POLL_INTERVAL=POLL_SECONDS,
            BLOCK_DUMPER_LOOKBACK_ENABLED=False,
        ),
    ):
        scheduler = task_scheduler_factory()
        _run_for(scheduler, chain, frozen_time, seconds=30, advance_main=True)

    # Seeded cursor 1050 made main's rising head (998..1000) immediately suspect on the very first poll.
    assert _processed_blocks() == [1050, 1053, 1054, 1055]
    assert chain.reads.count(MAIN) == 1
    assert chain.reads.count(BACKUP) == 6


@pytest.mark.django_db
def test_setting_max_lag_blocks_to_none_disables_lag_checks_but_keeps_transport_failover(chain) -> None:
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain.head = 1020
    chain.finalized_head = 1018
    chain.heads[MAIN] = 1000

    with (
        freeze_time("2026-01-01 00:00:00") as frozen_time,
        override_settings(
            BITTENSOR_NETWORK=MAIN,
            BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
            BLOCK_DUMPER_START_FROM_BLOCK=997,
            BLOCK_DUMPER_POLL_INTERVAL=POLL_SECONDS,
            BLOCK_DUMPER_LOOKBACK_ENABLED=False,
            BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS=None,
        ),
    ):
        scheduler = task_scheduler_factory()
        _run_for(scheduler, chain, frozen_time, seconds=60)
        assert BACKUP not in chain.connections
        assert _processed_blocks() == [998]

        chain.unreachable.add(MAIN)
        _run_for(scheduler, chain, frozen_time, seconds=10)

    assert BACKUP in chain.connections
    assert _processed_blocks() == [998, 1023]


@pytest.mark.django_db
def test_default_stall_threshold_is_three_times_the_longest_block_dumper_block_time(chain, celery_test_app) -> None:
    BlockDumper(celery_app=Celery("fast_app"), block_time_seconds=10)
    BlockDumper(celery_app=celery_test_app, block_time_seconds=60)
    block_task(finalized=True)(task_at_the_finalized_head_of_a_pool)
    chain.head = 1050
    chain.finalized_head = 1048
    chain.heads[MAIN] = 1000

    with (
        freeze_time("2026-01-01 00:00:00") as frozen_time,
        override_settings(
            BITTENSOR_NETWORK=MAIN,
            BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
            BLOCK_DUMPER_START_FROM_BLOCK=997,
            BLOCK_DUMPER_POLL_INTERVAL=POLL_SECONDS,
            BLOCK_DUMPER_LOOKBACK_ENABLED=False,
        ),
    ):
        scheduler = task_scheduler_factory()
        # Through t=175 s (< 3 * 60 = 180 s), main's stalled head does not trigger a backup comparison.
        _run_for(scheduler, chain, frozen_time, seconds=180)
        assert BACKUP not in chain.connections
        assert _processed_blocks() == [998]

        # At t=180 s, the scaled stall threshold is reached and backup is probed.
        _run_for(scheduler, chain, frozen_time, seconds=5)

    assert BACKUP in chain.connections
    assert _processed_blocks() == [998, 1063]
