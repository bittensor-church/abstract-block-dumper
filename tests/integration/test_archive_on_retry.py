"""
A task that is sent a second time reads its block from the archive network.

A regular node drops a block once it is more than 300 behind the chain head, and a block
can get that old while its task waits for a retry or sits lost until the stuck-task sweep
finds it. The archive network holds every block but the newest few, so a retry or a
re-dispatch reads from there. Only an attempt less than 10 blocks old stays on the regular
network: its block may not have reached the archive network yet.
"""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from django.test import override_settings
from django.utils import timezone
from freezegun import freeze_time

import abstract_block_dumper._internal.services.utils as abd_utils
from abstract_block_dumper._internal.dal.db_clock import db_now_offset
from abstract_block_dumper._internal.services.backfill_scheduler import HEAD_REFRESH_SECONDS, backfill_scheduler_factory
from abstract_block_dumper._internal.services.block_processor import block_processor_factory
from abstract_block_dumper._internal.services.reconciler import queue_reconciler_factory
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.dumper import BlockDumper, Queue
from tests.fatories import TaskAttemptFactory

BLOCK = 1000
NOW = datetime(2026, 1, 1, tzinfo=UTC)
PENDING = TaskAttempt.Status.PENDING
LIVE = Queue("archive-live")
TTL_BACKFILL = Queue("archive-ttl", message_ttl=60)
REGULAR = {"block_number": BLOCK}
ARCHIVE = {"block_number": BLOCK, "_use_archive_network": True}
BLOCK_TASK_ARCHIVE_USAGE = "abstract_block_dumper.v1.decorators.increment_archive_network_usage"
DUMPER_ARCHIVE_USAGE = "abstract_block_dumper._internal.services.queue_executor.increment_archive_network_usage"
BACKFILL_SLEEP = "abstract_block_dumper._internal.services.backfill_scheduler.time.sleep"
# The first retry runs 5 s after the failure.
FAST_RETRIES = override_settings(BLOCK_TASK_FAST_RETRY_ATTEMPTS=2, BLOCK_TASK_FAST_RETRY_DELAY_SECONDS=5)


def fails(block_number: int, **kwargs: Any) -> None:
    msg = f"Transient RPC error for block {block_number}"
    raise RuntimeError(msg)


def succeeds(block_number: int, **kwargs: Any) -> int:
    return block_number


@pytest.fixture
def dumper(celery_test_app) -> BlockDumper:
    return BlockDumper(celery_app=celery_test_app, block_time_seconds=6)


def _attempt(func, *, age: timedelta, **fields: Any) -> TaskAttempt:
    """A PENDING attempt for `BLOCK` that was created `age` ago."""
    attempt = TaskAttemptFactory(
        block_number=BLOCK, executable_path=abd_utils.get_executable_path(func), status=PENDING, **fields
    )
    TaskAttempt.objects.filter(id=attempt.id).update(created_at=timezone.now() - age)
    return attempt


def _lose_message(attempt: TaskAttempt) -> None:
    """Make the attempt look sent an hour ago and never picked up."""
    TaskAttempt.objects.filter(id=attempt.id).update(
        updated_at=timezone.now() - timedelta(hours=1), dispatched_at=db_now_offset(-3600)
    )


# --- retries of @block_task tasks ---


@pytest.mark.django_db
@freeze_time(NOW)
@FAST_RETRIES
@pytest.mark.parametrize(
    ("age", "expected_kwargs"),
    [(timedelta(seconds=114), REGULAR), (timedelta(seconds=115), ARCHIVE)],
    ids=["its block may not be on the archive network yet", "its block is on the archive network"],
)
def test_block_task_retry_reads_the_archive_network_once_its_block_is_there(age, expected_kwargs):
    # 10 blocks at 12 s per block are 120 s, counted up to the time the retry runs.
    celery_task = block_task(fails)
    _attempt(fails, age=age)

    with patch.object(celery_task, "apply_async") as apply_async:
        celery_task(BLOCK)

    assert apply_async.call_args.kwargs["kwargs"] == expected_kwargs


@pytest.mark.django_db
@freeze_time(NOW)
@FAST_RETRIES
def test_block_task_retry_of_a_run_on_the_archive_network_stays_there():
    """A backfill sends a fresh attempt for an old block; its retries must not fall back to a regular node."""
    celery_task = block_task(fails)
    _attempt(fails, age=timedelta(0))

    with patch.object(celery_task, "apply_async") as apply_async:
        celery_task(BLOCK, _use_archive_network=True)

    assert apply_async.call_args.kwargs["kwargs"] == ARCHIVE


@pytest.mark.django_db
@freeze_time(NOW)
@FAST_RETRIES
@pytest.mark.parametrize(("age", "expected_count"), [(timedelta(0), 0), (timedelta(hours=1), 1)])
def test_block_task_retry_sent_to_the_archive_network_counts_as_archive_usage(age, expected_count):
    celery_task = block_task(fails)
    _attempt(fails, age=age)

    with patch.object(celery_task, "apply_async"), patch(BLOCK_TASK_ARCHIVE_USAGE) as archive_usage:
        celery_task(BLOCK)

    assert archive_usage.call_count == expected_count


# --- retries of BlockDumper tasks ---


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("age", "expected_kwargs"),
    [(timedelta(seconds=30), REGULAR), (timedelta(seconds=90), ARCHIVE)],
    ids=["its block may not be on the archive network yet", "its block is on the archive network"],
)
def test_block_dumper_retry_reads_the_archive_network_once_its_block_is_there(dumper, age, expected_kwargs):
    # 10 blocks at this dumper's 6 s per block are 60 s; the first retry runs 5 s after the failure.
    celery_task = dumper.block_task(live_queue=LIVE)(fails)
    _attempt(fails, age=age, dispatch_queue=LIVE.name)

    with patch.object(celery_task, "apply_async") as apply_async, patch(DUMPER_ARCHIVE_USAGE) as archive_usage:
        celery_task(BLOCK)

    assert apply_async.call_args.kwargs["kwargs"] == expected_kwargs
    assert archive_usage.call_count == (expected_kwargs == ARCHIVE)


# --- the stuck-task sweep ---


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("age", "expected_hint"),
    [(timedelta(seconds=60), False), (timedelta(hours=1), True)],
    ids=["its block may not be on the archive network yet", "its block is on the archive network"],
)
def test_sweep_sends_a_stuck_block_task_attempt_to_the_archive_network_without_knowing_the_head(age, expected_hint):
    celery_task = block_task(succeeds)
    _lose_message(_attempt(succeeds, age=age))

    with patch.object(celery_task, "apply_async") as apply_async:
        recovered = block_processor_factory().reconcile_stuck_tasks(stale_after_seconds=1800, limit=10, head_block=None)

    assert recovered == 1
    assert apply_async.call_args.kwargs["kwargs"] == {"block_number": BLOCK, "_use_archive_network": expected_hint}


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("queue", "age", "expected_hint"),
    [
        (LIVE, timedelta(seconds=30), False),
        (LIVE, timedelta(hours=1), True),
        (TTL_BACKFILL, timedelta(seconds=30), False),
        (TTL_BACKFILL, timedelta(hours=1), True),
    ],
    ids=[
        "stuck, its block may not be on the archive network yet",
        "stuck, its block is on the archive network",
        "message expired, its block may not be on the archive network yet",
        "message expired, its block is on the archive network",
    ],
)
def test_sweep_sends_a_lost_block_dumper_attempt_to_the_archive_network_without_knowing_the_head(
    dumper, queue, age, expected_hint
):
    celery_task = dumper.block_task(live_queue=LIVE, backfill_queue=TTL_BACKFILL)(succeeds)
    _lose_message(_attempt(succeeds, age=age, celery_queue_override=queue.name, dispatch_queue=queue.name))

    with patch.object(celery_task, "apply_async") as apply_async:
        recovered = queue_reconciler_factory().reconcile(stale_after_seconds=1800, limit=10, head_block=None)

    assert recovered == 1
    assert apply_async.call_args.kwargs["kwargs"] == {"block_number": BLOCK, "_use_archive_network": expected_hint}


# --- first sends by a long backfill ---


@pytest.mark.django_db
@patch("abstract_block_dumper._internal.services.utils.get_bittensor_client")
def test_long_backfill_of_a_block_task_measures_each_block_against_a_fresh_head(mock_get_bittensor_client):
    """A rate-limited backfill runs for hours; the head read when it started says little about its last blocks."""
    chain = mock_get_bittensor_client.return_value
    chain.block = 1100  # both blocks are about 100 behind when the backfill starts
    celery_task = block_task(succeeds)
    scheduler = backfill_scheduler_factory(from_block=1000, to_block=1001, rate_limit=1)

    with freeze_time(NOW) as frozen:

        def the_chain_moves_while_the_backfill_waits(_seconds):
            chain.block = 1500
            frozen.tick(timedelta(seconds=HEAD_REFRESH_SECONDS))

        with (
            patch.object(celery_task, "apply_async") as apply_async,
            patch(BACKFILL_SLEEP, side_effect=the_chain_moves_while_the_backfill_waits),
        ):
            scheduler.start()

    assert [call.kwargs["kwargs"] for call in apply_async.call_args_list] == [
        {"block_number": 1000, "_use_archive_network": False},
        {"block_number": 1001, "_use_archive_network": True},
    ]
