"""Archive routing on retry, recovery and backfill."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from django.test import override_settings
from django.utils import timezone
from freezegun import freeze_time

import abstract_block_dumper._internal.services.utils as abd_utils
from abstract_block_dumper._internal.dal.db_clock import db_now_offset
from abstract_block_dumper._internal.services import metrics
from abstract_block_dumper._internal.services.backfill_scheduler import HEAD_REFRESH_SECONDS, backfill_scheduler_factory
from abstract_block_dumper._internal.services.block_processor import block_processor_factory
from abstract_block_dumper._internal.services.reconciler import queue_reconciler_factory
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.dumper import BlockDumper, Queue
from tests.fatories import TaskAttemptFactory

pytestmark = pytest.mark.django_db

BLOCK = 1000
NOW = datetime(2026, 1, 1, tzinfo=UTC)
PENDING = TaskAttempt.Status.PENDING
LIVE = Queue("archive-live")
TTL_BACKFILL = Queue("archive-ttl", message_ttl=5)
REGULAR = {"block_number": BLOCK}
ARCHIVE = {"block_number": BLOCK, "_use_archive_network": True}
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


def _attempt(func, *, age_seconds: int, **fields: Any) -> TaskAttempt:
    attempt = TaskAttemptFactory(
        block_number=BLOCK, executable_path=abd_utils.get_executable_path(func), status=PENDING, **fields
    )
    TaskAttempt.objects.filter(id=attempt.id).update(created_at=timezone.now() - timedelta(seconds=age_seconds))
    return attempt


def _lose_message(attempt: TaskAttempt) -> None:
    TaskAttempt.objects.filter(id=attempt.id).update(
        updated_at=timezone.now() - timedelta(seconds=20), dispatched_at=db_now_offset(-20)
    )


@pytest.fixture
def archive_counter():
    with patch.object(metrics, "PROMETHEUS_AVAILABLE", True), patch.object(metrics, "ARCHIVE_NETWORK_USAGE") as counter:
        yield counter


@freeze_time(NOW)
@FAST_RETRIES
@pytest.mark.parametrize(
    ("age_seconds", "initial_archive", "expected_kwargs"),
    [(114, False, REGULAR), (115, False, ARCHIVE), (0, True, ARCHIVE)],
)
def test_block_task_retry_archive_hint(age_seconds, initial_archive, expected_kwargs, archive_counter):
    # The retry runs five seconds later. At 12 seconds per block the cutoff is 120 seconds.
    celery_task = block_task(fails)
    _attempt(fails, age_seconds=age_seconds)

    with patch.object(celery_task, "apply_async") as send:
        celery_task(BLOCK, _use_archive_network=initial_archive)

    assert send.call_args.kwargs["kwargs"] == expected_kwargs
    assert archive_counter.inc.call_count == (expected_kwargs == ARCHIVE)


@pytest.mark.parametrize(("age_seconds", "expected_kwargs"), [(30, REGULAR), (90, ARCHIVE)])
def test_block_dumper_retry_uses_configured_block_time(dumper, age_seconds, expected_kwargs, archive_counter):
    celery_task = dumper.block_task(live_queue=LIVE)(fails)
    _attempt(fails, age_seconds=age_seconds, dispatch_queue=LIVE.name)

    with patch.object(celery_task, "apply_async") as send:
        celery_task(BLOCK)

    assert send.call_args.kwargs["kwargs"] == expected_kwargs
    assert archive_counter.inc.call_count == (expected_kwargs == ARCHIVE)


@pytest.mark.parametrize(("age_seconds", "expected_hint"), [(60, False), (3600, True)])
def test_stuck_block_task_archive_hint_without_a_head(age_seconds, expected_hint):
    celery_task = block_task(succeeds)
    _lose_message(_attempt(succeeds, age_seconds=age_seconds))

    with patch.object(celery_task, "apply_async") as apply_async:
        recovered = block_processor_factory().reconcile_stuck_tasks(stale_after_seconds=15, limit=10, head_block=None)

    assert recovered == 1
    assert apply_async.call_args.kwargs["kwargs"] == {"block_number": BLOCK, "_use_archive_network": expected_hint}


@pytest.mark.parametrize("queue", [LIVE, TTL_BACKFILL], ids=["stuck", "expired"])
@pytest.mark.parametrize(("age_seconds", "expected_hint"), [(30, False), (3600, True)])
def test_lost_block_dumper_archive_hint_without_a_head(dumper, queue, age_seconds, expected_hint):
    celery_task = dumper.block_task(live_queue=LIVE, backfill_queue=TTL_BACKFILL)(succeeds)
    _lose_message(
        _attempt(succeeds, age_seconds=age_seconds, celery_queue_override=queue.name, dispatch_queue=queue.name)
    )

    with patch.object(celery_task, "apply_async") as apply_async:
        recovered = queue_reconciler_factory().reconcile(stale_after_seconds=15, limit=10, head_block=None)

    assert recovered == 1
    assert apply_async.call_args.kwargs["kwargs"] == {"block_number": BLOCK, "_use_archive_network": expected_hint}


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
