"""
A task must read its block from the right network on every run.

A regular node drops a block once it is more than 300 behind the chain head. Whoever sends a
task knows the head at that moment, so it records on the attempt when the block will get
that old: 251 blocks behind, 50 blocks early, to be safe against a head that was read a
while ago. A worker compares that time with the clock before every run, first runs and
retries alike, without asking the chain.
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import PropertyMock, patch

import pytest
from django.test import override_settings
from django.utils import timezone
from freezegun import freeze_time

import abstract_block_dumper._internal.services.utils as abd_utils
from abstract_block_dumper._internal.dal.db_clock import db_now_offset
from abstract_block_dumper._internal.dal.memory_registry import task_registry
from abstract_block_dumper._internal.services.backfill_scheduler import HEAD_REFRESH_SECONDS, backfill_scheduler_factory
from abstract_block_dumper._internal.services.block_processor import block_processor_factory
from abstract_block_dumper._internal.services.executor import CeleryExecutor
from abstract_block_dumper._internal.services.queue_backfiller import QueueBackfiller
from abstract_block_dumper._internal.services.queue_executor import QueueExecutor
from abstract_block_dumper._internal.services.scheduler import task_scheduler_factory
from abstract_block_dumper._internal.services.window_backfiller import WindowBackfiller
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from abstract_block_dumper.v1.dumper import BlockDumper, Queue, RetryPolicy

RECEIVED_HINTS: list[bool] = []
BLOCK = 1000
QUEUE = Queue("archive-flag")
# Counts runs a worker switched to the archive network; runs sent with the flag are counted when sent.
SWITCHED_TO_ARCHIVE = "abstract_block_dumper._internal.services.archive_network.increment_archive_network_usage"
RETRY_SENT_TO_ARCHIVE = "abstract_block_dumper.v1.decorators.increment_archive_network_usage"
BACKFILL_SLEEP = "abstract_block_dumper._internal.services.backfill_scheduler.time.sleep"
NOW = datetime(2026, 1, 1, tzinfo=UTC)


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
    yield
    RECEIVED_HINTS.clear()


@pytest.fixture
def dumper(celery_test_app) -> BlockDumper:
    return BlockDumper(celery_app=celery_test_app, block_time_seconds=6)


def _block_task(func):
    """Declare `func` with `@block_task`; returns its Celery task and registry item."""
    celery_task = block_task(func)
    return celery_task, task_registry.get_by_executable_path(abd_utils.get_executable_path(func))


def _dumper_task(dumper: BlockDumper, func):
    """Declare `func` on a `BlockDumper` queue; returns its Celery task and registry item."""
    celery_task = dumper.block_task(live_queue=QUEUE, backfill_queue=QUEUE)(func)
    return celery_task, task_registry.get_by_executable_path(abd_utils.get_executable_path(func))


def _attempt(func, *, archive_in: float | None = None) -> TaskAttempt:
    """A PENDING attempt whose block needs the archive network `archive_in` seconds from now (None: not recorded)."""
    attempt = TaskAttempt.objects.create(
        block_number=BLOCK,
        executable_path=abd_utils.get_executable_path(func),
        status=TaskAttempt.Status.PENDING,
    )
    if archive_in is not None:
        _set_archive_in(archive_in)
    return attempt


def _set_archive_in(seconds: float) -> None:
    TaskAttempt.objects.filter(block_number=BLOCK).update(archive_after=db_now_offset(seconds))


def _seconds_until_archive() -> float:
    return (TaskAttempt.objects.get(block_number=BLOCK).archive_after - timezone.now()).total_seconds()


def _release_for_retry() -> None:
    """Stand in for the retry message becoming due: the attempt is PENDING again."""
    TaskAttempt.objects.filter(block_number=BLOCK).update(status=TaskAttempt.Status.PENDING)


# --- sending: when the block will need the archive network is recorded on the attempt ---


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("blocks_behind", "expected_seconds"),
    [(0, 3012), (200, 612), (250, 12), (251, 0), (900, 0)],
    ids=["at the head", "51 blocks to go", "1 block to go", "just reached", "long past"],
)
def test_backfilling_a_block_task_records_when_the_block_needs_the_archive_network(blocks_behind, expected_seconds):
    celery_task, item = _block_task(archive_aware_task)

    with patch.object(celery_task, "apply_async"):
        WindowBackfiller(CeleryExecutor()).submit_block(item, BLOCK, {}, set(), head_block=BLOCK + blocks_behind)

    # 12 s per block until the block is 251 behind the head.
    assert _seconds_until_archive() == pytest.approx(expected_seconds, abs=5)


@pytest.mark.django_db
def test_backfilling_a_block_dumper_task_records_it_at_the_dumpers_block_time(dumper):
    celery_task, item = _dumper_task(dumper, archive_aware_task)

    with patch.object(celery_task, "apply_async"):
        QueueBackfiller(QueueExecutor()).submit_block(item, BLOCK, {}, set(), head_block=BLOCK + 200)

    # 51 blocks to go at this dumper's 6 s per block.
    assert _seconds_until_archive() == pytest.approx(306, abs=5)


@pytest.mark.django_db
def test_live_block_task_records_a_full_window_ahead():
    celery_task, _ = _block_task(archive_aware_task)

    with patch.object(celery_task, "apply_async"):
        block_processor_factory().process_block(BLOCK)

    assert _seconds_until_archive() == pytest.approx(3012, abs=5)


@pytest.mark.django_db
def test_live_block_dumper_task_records_a_full_window_ahead(dumper):
    celery_task, _ = _dumper_task(dumper, archive_aware_task)

    with patch.object(celery_task, "apply_async"):
        block_processor_factory().process_block(BLOCK)

    assert _seconds_until_archive() == pytest.approx(1506, abs=5)


@pytest.mark.django_db
def test_sending_again_only_ever_moves_the_recorded_time_earlier():
    """A later send measured against an older head must not postpone the switch."""
    celery_task, item = _block_task(archive_aware_task)
    backfiller = WindowBackfiller(CeleryExecutor())
    recorded = []

    with patch.object(celery_task, "apply_async"):
        for blocks_behind in (200, 100, 240):
            backfiller.submit_block(item, BLOCK, {}, set(), head_block=BLOCK + blocks_behind)
            recorded.append(_seconds_until_archive())

    assert recorded == [pytest.approx(612, abs=5), pytest.approx(612, abs=5), pytest.approx(132, abs=5)]


@pytest.mark.django_db
def test_stuck_task_sweep_records_the_time_from_the_head_it_knows():
    celery_task, _ = _block_task(archive_aware_task)
    _attempt(archive_aware_task)
    TaskAttempt.objects.filter(block_number=BLOCK).update(updated_at=timezone.now() - timedelta(hours=1))

    with patch.object(celery_task, "apply_async"):
        recovered = block_processor_factory().reconcile_stuck_tasks(
            stale_after_seconds=1800, limit=10, head_block=BLOCK + 200
        )

    assert (recovered, _seconds_until_archive()) == (1, pytest.approx(612, abs=5))


@pytest.mark.django_db
@patch("abstract_block_dumper._internal.services.utils.get_bittensor_client")
def test_long_backfill_of_a_block_task_measures_each_block_against_a_fresh_head(mock_get_bittensor_client):
    """A rate-limited backfill runs for hours; the head read when it started says little about its last blocks."""
    chain = mock_get_bittensor_client.return_value
    chain.block = 1100  # both blocks are about 100 behind when the backfill starts
    celery_task, _ = _block_task(archive_aware_task)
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


@pytest.mark.django_db
@patch("abstract_block_dumper._internal.services.utils.get_bittensor_client")
def test_backfill_that_cannot_read_the_head_moves_its_last_known_head_on(mock_get_bittensor_client):
    """A head read 41 minutes ago is 205 blocks behind the chain; block 1001 is 304 behind by now, not 99."""
    chain = mock_get_bittensor_client.return_value
    reads = {"failing": False}

    def read_head():
        if reads["failing"]:
            msg = "connection lost"
            raise ConnectionError(msg)
        return 1100

    type(chain).block = PropertyMock(side_effect=read_head)
    celery_task, _ = _block_task(archive_aware_task)
    scheduler = backfill_scheduler_factory(from_block=1000, to_block=1001, rate_limit=1)

    with freeze_time(NOW) as frozen:

        def the_connection_drops_while_the_backfill_waits(_seconds):
            reads["failing"] = True
            frozen.tick(timedelta(seconds=205 * 12))

        with (
            patch.object(celery_task, "apply_async") as apply_async,
            patch(BACKFILL_SLEEP, side_effect=the_connection_drops_while_the_backfill_waits),
        ):
            scheduler.start()

    assert [call.kwargs["kwargs"] for call in apply_async.call_args_list] == [
        {"block_number": 1000, "_use_archive_network": False},
        {"block_number": 1001, "_use_archive_network": True},
    ]


# --- running a @block_task ---------------------------------------------------------------


@pytest.mark.django_db
def test_first_run_after_a_long_wait_in_the_queue_reads_the_archive_network():
    """The flag was right when the task was sent; the block got too old before a worker took it."""
    celery_task, _ = _block_task(archive_aware_task)
    _attempt(archive_aware_task, archive_in=-1)

    with patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(block_number=BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, switched.call_count) == ([True], 1)


@pytest.mark.django_db
def test_run_before_the_recorded_time_stays_on_the_regular_network():
    celery_task, _ = _block_task(archive_aware_task)
    _attempt(archive_aware_task, archive_in=600)

    with patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(block_number=BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, switched.call_count) == ([False], 0)


@pytest.mark.django_db
def test_retry_of_a_block_that_got_too_old_between_attempts_reads_the_archive_network():
    celery_task, _ = _block_task(failing_archive_aware_task)
    _attempt(failing_archive_aware_task, archive_in=600)

    with patch.object(celery_task, "apply_async") as apply_async, patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(block_number=BLOCK, _use_archive_network=False)

        _set_archive_in(-1)
        _release_for_retry()
        celery_task(**apply_async.call_args.kwargs["kwargs"])

    assert (RECEIVED_HINTS, switched.call_count) == ([False, True], 1)


@pytest.mark.django_db
def test_retry_of_a_run_on_the_archive_network_is_sent_with_the_flag():
    """An attempt sent before the time was recorded keeps the archive network across retries."""
    celery_task, _ = _block_task(failing_archive_aware_task)
    _attempt(failing_archive_aware_task)

    with patch.object(celery_task, "apply_async") as apply_async, patch(RETRY_SENT_TO_ARCHIVE) as counted:
        celery_task(block_number=BLOCK, _use_archive_network=True)

        retry_kwargs = apply_async.call_args.kwargs["kwargs"]
        sent_to_archive = counted.call_count
        _release_for_retry()
        celery_task(**retry_kwargs)

    assert (retry_kwargs, sent_to_archive, RECEIVED_HINTS) == (
        {"block_number": BLOCK, "_use_archive_network": True},
        1,
        [True, True],
    )


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("age_seconds", "expected_hint"),
    [(100, False), (140, True)],
    ids=["created less than 10 blocks ago", "created more than 10 blocks ago"],
)
def test_attempt_without_a_recorded_time_reads_the_archive_network_unless_just_created(age_seconds, expected_hint):
    """
    Such an attempt predates the upgrade or was sent while no chain head was known.

    Nothing says how old its block is, and the archive network holds every block except
    the newest few, which only a task created moments ago can be for.
    """
    celery_task, _ = _block_task(archive_aware_task)
    _attempt(archive_aware_task)
    TaskAttempt.objects.filter(block_number=BLOCK).update(created_at=timezone.now() - timedelta(seconds=age_seconds))

    celery_task(block_number=BLOCK)

    assert RECEIVED_HINTS == [expected_hint]


@pytest.mark.django_db
def test_task_without_var_keyword_runs_as_before():
    """A function without **kwargs never receives the flag."""
    celery_task, _ = _block_task(plain_task)
    _attempt(plain_task, archive_in=-1)

    celery_task(block_number=BLOCK)

    assert TaskAttempt.objects.get(block_number=BLOCK).status == TaskAttempt.Status.SUCCESS


# --- running a BlockDumper task ----------------------------------------------------------


@pytest.mark.django_db
def test_block_dumper_first_run_after_a_long_wait_in_the_queue_reads_the_archive_network(dumper):
    celery_task, _ = _dumper_task(dumper, archive_aware_task)
    _attempt(archive_aware_task, archive_in=-1)

    with patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, switched.call_count) == ([True], 1)


@pytest.mark.django_db
def test_block_dumper_run_before_the_recorded_time_stays_on_the_regular_network(dumper):
    celery_task, _ = _dumper_task(dumper, archive_aware_task)
    _attempt(archive_aware_task, archive_in=600)

    with patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(BLOCK, _use_archive_network=False)

    assert (RECEIVED_HINTS, switched.call_count) == ([False], 0)


@pytest.mark.django_db
def test_block_dumper_retry_of_a_block_that_got_too_old_between_attempts_reads_the_archive_network(dumper):
    celery_task, _ = _dumper_task(dumper, failing_archive_aware_task)
    _attempt(failing_archive_aware_task, archive_in=600)

    with patch.object(celery_task, "apply_async") as apply_async, patch(SWITCHED_TO_ARCHIVE) as switched:
        celery_task(BLOCK, _use_archive_network=False)

        _set_archive_in(-1)
        celery_task(**apply_async.call_args.kwargs["kwargs"])

    assert (RECEIVED_HINTS, switched.call_count) == ([False, True], 1)


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("age_seconds", "expected_hint"),
    [(50, False), (70, True)],
    ids=["created less than 10 blocks ago", "created more than 10 blocks ago"],
)
def test_block_dumper_attempt_without_a_recorded_time_reads_the_archive_network_unless_just_created(
    dumper, age_seconds, expected_hint
):
    celery_task, _ = _dumper_task(dumper, archive_aware_task)
    _attempt(archive_aware_task)
    TaskAttempt.objects.filter(block_number=BLOCK).update(created_at=timezone.now() - timedelta(seconds=age_seconds))

    celery_task(BLOCK)

    assert RECEIVED_HINTS == [expected_hint]


@pytest.mark.django_db
@pytest.mark.parametrize("has_latest_task", [False, True], ids=["finalized only", "finalized registered first"])
@pytest.mark.parametrize("use_dumper", [False, True], ids=["decorator", "dumper"])
@override_settings(BLOCK_DUMPER_START_FROM_BLOCK=999)
def test_finalized_live_and_lookback_tasks_use_the_latest_height_for_archive(dumper, has_latest_task, use_dumper):
    if use_dumper:
        dumper.block_task(live_queue=QUEUE, backfill_queue=QUEUE, finalized=True, backfilling_lookback=1)(
            archive_aware_task
        )
    else:
        block_task(finalized=True, backfilling_lookback=1)(archive_aware_task)
    if has_latest_task:
        block_task(plain_task)

    with (
        patch("abstract_block_dumper._internal.services.utils.get_bittensor_client") as get_client,
        patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=KeyboardInterrupt),
    ):
        get_client.return_value.block = 1301
        get_client.return_value.finalized_block = 1000
        task_scheduler_factory().start()

    assert list(
        TaskAttempt.objects.filter(executable_path=abd_utils.get_executable_path(archive_aware_task))
        .order_by("block_number")
        .values_list("block_number", "execution_result")
    ) == [(999, "Processed block 999"), (1000, "Processed block 1000")]
    assert RECEIVED_HINTS == [True, True]


@pytest.mark.django_db
@pytest.mark.parametrize("delay", [48, 84], ids=["within head cache lifetime", "refresh fails"])
def test_backfill_estimate_cannot_give_up_a_block_at_the_observed_tip(celery_test_app, delay):
    queue = Queue("short-age", retry=RetryPolicy(give_up_after_blocks=3))
    BlockDumper(celery_app=celery_test_app).block_task(live_queue=queue)(archive_aware_task)
    with (
        patch("abstract_block_dumper._internal.services.utils.get_bittensor_client") as get_client,
        freeze_time(timezone.now()) as clock,
        patch(BACKFILL_SLEEP, side_effect=lambda seconds: clock.tick(timedelta(seconds=seconds))),
    ):
        type(get_client.return_value).block = PropertyMock(side_effect=[1001, ConnectionError("head unavailable")])
        backfill_scheduler_factory(from_block=1000, to_block=1001, rate_limit=delay).start()

    assert list(
        TaskAttempt.objects.order_by("block_number").values_list("block_number", "status", "give_up_reason")
    ) == [
        (1000, TaskAttempt.Status.SUCCESS, None),
        (1001, TaskAttempt.Status.SUCCESS, None),
    ]


@pytest.mark.django_db
@override_settings(BLOCK_DUMPER_START_FROM_BLOCK=1000, BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS=60)
def test_sweep_estimates_archive_routing_but_recovers_a_block_at_the_observed_tip(celery_test_app):
    queue = Queue("short-age", retry=RetryPolicy(give_up_after_blocks=3))
    BlockDumper(celery_app=celery_test_app).block_task(live_queue=queue)(archive_aware_task)
    # A lost submission whose give-up deadline was never written.
    attempt = _attempt(archive_aware_task)
    TaskAttempt.objects.filter(pk=attempt.pk).update(dispatch_queue=queue.name)
    with (
        patch("abstract_block_dumper._internal.services.utils.get_bittensor_client") as get_client,
        freeze_time(timezone.now()) as clock,
    ):
        type(get_client.return_value).block = PropertyMock(side_effect=[1000, ConnectionError("head unavailable")])

        waits = iter([timedelta(hours=2)])

        def sleep(_seconds):
            advance = next(waits, None)
            if advance is None:
                raise KeyboardInterrupt
            clock.tick(advance)

        with patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=sleep):
            task_scheduler_factory().start()

    attempt.refresh_from_db()
    assert (attempt.status, attempt.give_up_reason, RECEIVED_HINTS) == (TaskAttempt.Status.SUCCESS, None, [True])


@pytest.mark.django_db
@override_settings(BLOCK_DUMPER_START_FROM_BLOCK=999)
def test_unavailable_latest_head_does_not_stop_finalized_work():
    block_task(finalized=True)(archive_aware_task)
    with (
        patch("abstract_block_dumper._internal.services.utils.get_bittensor_client") as get_client,
        patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=KeyboardInterrupt),
    ):
        type(get_client.return_value).block = PropertyMock(side_effect=ConnectionError("latest head unavailable"))
        get_client.return_value.finalized_block = BLOCK
        task_scheduler_factory().start()

    attempt = TaskAttempt.objects.get(block_number=BLOCK)
    assert (attempt.status, attempt.execution_result, RECEIVED_HINTS) == (
        TaskAttempt.Status.SUCCESS,
        "Processed block 1000",
        [False],
    )
