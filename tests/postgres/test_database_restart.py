"""
A PostgreSQL restart drops the connection a long-running loop holds, and the loop has to open a new one.

These tests run against a real PostgreSQL when BLOCK_DUMPER_TEST_POSTGRES_URL is set, e.g.
postgres://block_dumper:block_dumper123@localhost:5434/block_dumper: tests/settings.py then makes it
the default database of the whole run, so pass this directory alone. A restart is played by
terminating the loop's session from another one while the loop sleeps, which is what the server
does to every session when it goes down.

The live scheduler's poll right after the restart finds no new block and only sweeps, outside any
transaction, as an idle scheduler does: a transaction failing on the dead connection would make
Django drop the connection on its own, and the scheduler would recover even without its upkeep.
The `database_restarts` fixture closes the test's connection at teardown, so a loop that never
recovered does not leave its dead connection to the database flush.
"""

import threading
from collections.abc import Callable, Iterator
from unittest.mock import patch

import pytest
import structlog
from django.conf import settings
from django.db import connection
from django.test import override_settings

from abstract_block_dumper._internal.services.backfill_scheduler import backfill_scheduler_factory
from abstract_block_dumper._internal.services.scheduler import task_scheduler_factory
from abstract_block_dumper.models import TaskAttempt
from abstract_block_dumper.v1.decorators import block_task
from tests.fake_chain import FakeChain

pytestmark = pytest.mark.skipif(
    settings.DATABASES["default"]["ENGINE"] != "django.db.backends.postgresql",
    reason="BLOCK_DUMPER_TEST_POSTGRES_URL is not set",
)

SUCCESS = TaskAttempt.Status.SUCCESS

TERMINATE_OTHER_SESSIONS = """
    SELECT pg_terminate_backend(pid)
    FROM pg_stat_activity
    WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()
"""


def _record_block(block_number: int) -> int:
    return block_number


def _stored_attempts() -> list[tuple[int, str]]:
    return list(TaskAttempt.objects.order_by("block_number").values_list("block_number", "status"))


def _error_events(logs: list[dict]) -> list[str]:
    return [entry["event"] for entry in logs if entry["log_level"] == "error"]


@pytest.fixture
def record_block_task():
    block_task(_record_block)


class _BackfillSubtensor:
    """The `bt.Subtensor` the backfill scheduler reads the chain head from."""

    def __init__(self, chain: FakeChain) -> None:
        self._chain = chain

    @property
    def block(self) -> int:
        return self._chain.head


@pytest.fixture
def chain() -> Iterator[FakeChain]:
    chain = FakeChain(head=101)
    with (
        patch("abstract_block_dumper._internal.providers.bittensor_client.pinned_client", chain.client),
        patch(
            "abstract_block_dumper._internal.services.utils.get_bittensor_client",
            return_value=_BackfillSubtensor(chain),
        ),
    ):
        yield chain


@pytest.fixture
def connection_lifetime(request, monkeypatch):
    conn_max_age, conn_health_checks = request.param
    monkeypatch.setitem(connection.settings_dict, "CONN_MAX_AGE", conn_max_age)
    monkeypatch.setitem(connection.settings_dict, "CONN_HEALTH_CHECKS", conn_health_checks)
    connection.close()


@pytest.fixture
def database_restarts() -> Iterator[list[list[tuple[bool]]]]:
    restarts: list[list[tuple[bool]]] = []
    yield restarts
    connection.close()


@pytest.fixture
def restart_database(database_restarts) -> Callable[[], None]:
    def restart() -> None:
        def terminate() -> None:
            try:
                with connection.cursor() as cursor:
                    cursor.execute(TERMINATE_OTHER_SESSIONS)
                    database_restarts.append(cursor.fetchall())
            finally:
                connection.close()

        worker = threading.Thread(target=terminate)
        worker.start()
        worker.join(timeout=10)

    return restart


def _run_scheduler(between_ticks: list[Callable[[], None]]) -> None:
    """Run the live scheduler, calling the next of `between_ticks` at each sleep and stopping after the last."""
    steps = iter(between_ticks)

    def sleep(_seconds: float) -> None:
        step = next(steps, None)
        if step is None:
            raise KeyboardInterrupt
        step()

    with (
        override_settings(BLOCK_DUMPER_START_FROM_BLOCK=100, BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS=0.001),
        patch("abstract_block_dumper._internal.services.scheduler.time.sleep", side_effect=sleep),
    ):
        task_scheduler_factory().start()


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("connection_lifetime", "expected_errors"),
    [
        pytest.param((0, False), [], id="connection per poll"),
        pytest.param((None, True), [], id="persistent connection with health checks"),
        pytest.param(
            (None, False),
            ["Stuck task reconciliation failed"],
            id="persistent connection without health checks",
        ),
    ],
    indirect=["connection_lifetime"],
)
def test_scheduler_resumes_after_a_database_restart(
    record_block_task, chain, connection_lifetime, restart_database, database_restarts, expected_errors
):
    with structlog.testing.capture_logs() as logs:
        _run_scheduler(
            [
                restart_database,
                lambda: setattr(chain, "head", 102),
                lambda: setattr(chain, "head", 103),
            ]
        )

    assert database_restarts == [[(True,)]]
    assert _stored_attempts() == [(101, SUCCESS), (102, SUCCESS), (103, SUCCESS)]
    assert _error_events(logs) == expected_errors


@pytest.mark.django_db
def test_scheduler_keeps_the_connection_of_an_enclosing_transaction(record_block_task, chain):
    with structlog.testing.capture_logs() as logs:
        _run_scheduler([])

    assert _stored_attempts() == [(101, SUCCESS)]
    assert _error_events(logs) == []


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("connection_lifetime", [(0, False)], indirect=True)
def test_backfill_resumes_after_a_database_restart(
    record_block_task, chain, connection_lifetime, restart_database, database_restarts
):
    sleeps = iter([restart_database])
    scheduler = backfill_scheduler_factory(from_block=101, to_block=103, rate_limit=1)

    with patch(
        "abstract_block_dumper._internal.services.backfill_scheduler.time.sleep",
        side_effect=lambda _seconds: next(sleeps, lambda: None)(),
    ):
        scheduler.start()

    assert database_restarts == [[(True,)]]
    assert _stored_attempts() == [(101, SUCCESS), (102, SUCCESS), (103, SUCCESS)]
