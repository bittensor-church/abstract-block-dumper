"""
A retried task must read its block from the right network.

``_use_archive_network`` is decided when a task is first sent and never reaches the
database. A block can cross the archive threshold while its task waits for a retry,
so the worker running a retry compares the block against the chain head itself. A
first run trusts the flag it was sent with and costs no head read.
"""

from unittest.mock import patch

import pytest

import abstract_block_dumper._internal.services.utils as abd_utils
from abstract_block_dumper._internal.services.archive_hint import reset_head_cache
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.dumper import BlockDumper, Queue
from tests.conftest import MockedSubtensor

RECEIVED_HINTS: list[bool] = []
BLOCK = 1000
# The block is 290 behind this head: still served by a regular node.
HEAD_BEFORE_THRESHOLD = BLOCK + 290
# The block is 306 behind this head: only the archive network still has it.
HEAD_PAST_THRESHOLD = BLOCK + 306
QUEUE = Queue("archive-flag")
# Counts runs a worker switched to the archive network; runs sent with the flag are counted when sent.
SWITCHED_TO_ARCHIVE = "abstract_block_dumper._internal.services.archive_hint.increment_archive_network_usage"


def archive_aware_task(block_number: int, **kwargs) -> str:
    """A consumer task that honors the hint, as the flag intends."""
    RECEIVED_HINTS.append(kwargs.get("_use_archive_network", False))
    return f"Processed block {block_number}"


def plain_task(block_number: int) -> str:
    """A consumer task that does not accept **kwargs, so it never sees the hint."""
    return f"Processed block {block_number}"


def failing_archive_aware_task(block_number: int, **kwargs) -> str:
    RECEIVED_HINTS.append(kwargs.get("_use_archive_network", False))
    msg = f"Transient RPC error for block {block_number}"
    raise RuntimeError(msg)


@pytest.fixture(autouse=True)
def clean_hint_state():
    RECEIVED_HINTS.clear()
    reset_head_cache()
    yield
    RECEIVED_HINTS.clear()
    reset_head_cache()


@pytest.fixture
def dumper(celery_test_app) -> BlockDumper:
    return BlockDumper(celery_app=celery_test_app)


def patched_head(subtensor: MockedSubtensor):
    return patch("abstract_block_dumper._internal.services.utils.get_bittensor_client", return_value=subtensor)


def _attempt(func, *, attempt_count: int = 0) -> TaskAttempt:
    return TaskAttempt.objects.create(
        block_number=BLOCK,
        executable_path=abd_utils.get_executable_path(func),
        status=TaskAttempt.Status.PENDING,
        attempt_count=attempt_count,
    )


def _release_for_retry() -> None:
    """Stand in for the retry message becoming due: the attempt is PENDING again."""
    TaskAttempt.objects.filter(block_number=BLOCK).update(status=TaskAttempt.Status.PENDING)


# --- @block_task -----------------------------------------------------------------


@pytest.mark.django_db
def test_first_run_trusts_its_flag_and_costs_no_head_read():
    celery_task = block_task(archive_aware_task)
    _attempt(archive_aware_task)
    subtensor = MockedSubtensor(current_block=HEAD_PAST_THRESHOLD)

    with patched_head(subtensor):
        celery_task(block_number=BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, subtensor.block_reads) == ([False], 0)


@pytest.mark.django_db
def test_retry_of_a_block_that_crossed_the_threshold_reads_the_archive_network():
    """The flag was right when the task was first sent and went stale while it waited."""
    celery_task = block_task(failing_archive_aware_task)
    _attempt(failing_archive_aware_task)
    subtensor = MockedSubtensor(current_block=HEAD_BEFORE_THRESHOLD)

    with (
        patched_head(subtensor),
        patch.object(celery_task, "apply_async") as apply_async,
        patch(SWITCHED_TO_ARCHIVE) as switched,
    ):
        celery_task(block_number=BLOCK, _use_archive_network=False)

        subtensor.set_current_block(HEAD_PAST_THRESHOLD)
        _release_for_retry()
        celery_task(**apply_async.call_args.kwargs["kwargs"])

    assert (RECEIVED_HINTS, switched.call_count) == ([False, True], 1)


@pytest.mark.django_db
def test_retry_keeps_the_archive_network_for_a_block_that_already_needed_it():
    """The retry message is rebuilt from the row, which never held the flag."""
    celery_task = block_task(failing_archive_aware_task)
    _attempt(failing_archive_aware_task)

    with (
        patched_head(MockedSubtensor(current_block=HEAD_PAST_THRESHOLD)),
        patch.object(celery_task, "apply_async") as apply_async,
    ):
        celery_task(block_number=BLOCK, _use_archive_network=True)

        retry_kwargs = apply_async.call_args.kwargs["kwargs"]
        assert "_use_archive_network" not in retry_kwargs
        _release_for_retry()
        celery_task(**retry_kwargs)

    assert RECEIVED_HINTS == [True, True]


@pytest.mark.django_db
def test_retry_of_a_recent_block_stays_on_the_regular_network():
    celery_task = block_task(archive_aware_task)
    _attempt(archive_aware_task, attempt_count=1)

    with patched_head(MockedSubtensor(current_block=HEAD_BEFORE_THRESHOLD)), patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(block_number=BLOCK)

    assert (RECEIVED_HINTS, switched.call_count) == ([False], 0)


@pytest.mark.django_db
def test_retry_of_a_task_without_var_keyword_costs_no_head_read():
    """A function without **kwargs never receives the flag, so resolving it would buy nothing."""
    celery_task = block_task(plain_task)
    _attempt(plain_task, attempt_count=1)
    subtensor = MockedSubtensor(current_block=HEAD_PAST_THRESHOLD)

    with patched_head(subtensor):
        celery_task(block_number=BLOCK)

    assert TaskAttempt.objects.get(block_number=BLOCK).status == TaskAttempt.Status.SUCCESS
    assert subtensor.block_reads == 0


# --- BlockDumper -----------------------------------------------------------------


@pytest.mark.django_db
def test_block_dumper_first_run_trusts_its_flag_and_costs_no_head_read(dumper):
    celery_task = dumper.block_task(live_queue=QUEUE, backfill_queue=QUEUE)(archive_aware_task)
    _attempt(archive_aware_task)
    subtensor = MockedSubtensor(current_block=HEAD_PAST_THRESHOLD)

    with patched_head(subtensor):
        celery_task(BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, subtensor.block_reads) == ([False], 0)


@pytest.mark.django_db
def test_block_dumper_retry_of_a_block_that_crossed_the_threshold_reads_the_archive_network(dumper):
    celery_task = dumper.block_task(live_queue=QUEUE, backfill_queue=QUEUE)(failing_archive_aware_task)
    _attempt(failing_archive_aware_task)
    subtensor = MockedSubtensor(current_block=HEAD_BEFORE_THRESHOLD)

    with (
        patched_head(subtensor),
        patch.object(celery_task, "apply_async") as apply_async,
        patch(SWITCHED_TO_ARCHIVE) as switched,
    ):
        celery_task(BLOCK, _use_archive_network=False)

        subtensor.set_current_block(HEAD_PAST_THRESHOLD)
        celery_task(**apply_async.call_args.kwargs["kwargs"])

    assert (RECEIVED_HINTS, switched.call_count) == ([False, True], 1)


@pytest.mark.django_db
def test_block_dumper_retry_of_a_recent_block_stays_on_the_regular_network(dumper):
    celery_task = dumper.block_task(live_queue=QUEUE, backfill_queue=QUEUE)(archive_aware_task)
    _attempt(archive_aware_task, attempt_count=1)

    with patched_head(MockedSubtensor(current_block=HEAD_BEFORE_THRESHOLD)), patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(BLOCK)

    assert (RECEIVED_HINTS, switched.call_count) == ([False], 0)
