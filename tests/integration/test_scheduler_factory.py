import time

import bittensor
import pytest
from celery import Celery
from django.test import override_settings

from abstract_block_dumper._internal.services.block_dumper import BlockDumper
from abstract_block_dumper._internal.services.scheduler import task_scheduler_factory

MAIN = "wss://main.example:443"
BACKUP = "wss://backup.example:443"
SECOND_BACKUP = "wss://second-backup.example:443"
FROM_SETTINGS = "wss://from-settings.example:443"
EXPLICIT = "wss://explicit.example:443"


@pytest.mark.django_db
def test_factory_reads_network_from_bittensor_network_setting(chain):
    """task_scheduler_factory() honors the BITTENSOR_NETWORK Django setting."""
    with override_settings(BITTENSOR_NETWORK=FROM_SETTINGS):
        scheduler = task_scheduler_factory()

    assert scheduler.bittensor_client.get_block() == 1000
    assert chain.connections == [FROM_SETTINGS]


@pytest.mark.django_db
def test_factory_explicit_network_overrides_setting(chain):
    """An explicit network argument wins over the BITTENSOR_NETWORK setting, and reads it without fallbacks."""
    chain.unreachable.add(EXPLICIT)

    with override_settings(BITTENSOR_NETWORK=FROM_SETTINGS, BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP]):
        scheduler = task_scheduler_factory(network=EXPLICIT)

    with pytest.raises(bittensor.RpcConnectionError, match=f"connection to {EXPLICIT} refused"):
        scheduler.bittensor_client.get_block()
    assert chain.connections == [EXPLICIT]


@pytest.mark.django_db
def test_head_reads_fall_back_to_the_fallback_endpoints_in_order(chain):
    chain.unreachable.update({MAIN, BACKUP})

    with override_settings(BITTENSOR_NETWORK=MAIN, BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP, SECOND_BACKUP]):
        scheduler = task_scheduler_factory()

    assert scheduler.bittensor_client.get_block(finalized=True) == 998
    assert chain.connections == [MAIN, BACKUP, SECOND_BACKUP]


@pytest.mark.django_db
@pytest.mark.parametrize(("finalized", "head"), [(False, 1000), (True, 998)], ids=["latest", "finalized"])
def test_an_error_answer_to_a_head_read_moves_head_reads_to_the_fallback_endpoint(chain, finalized, head):
    chain.erring.add(MAIN)

    with override_settings(BITTENSOR_NETWORK=MAIN, BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP]):
        scheduler = task_scheduler_factory()

    heads = [scheduler.bittensor_client.get_block(finalized=finalized) for _ in range(2)]

    assert heads == [head, head]
    assert chain.connections == [MAIN, BACKUP]
    assert chain.reads == [BACKUP, BACKUP]


@pytest.mark.django_db
@pytest.mark.parametrize("fallback_endpoints", [None, []], ids=["unset", "empty"])
def test_without_fallback_endpoints_head_reads_use_the_main_endpoint_alone(chain, fallback_endpoints):
    chain.unreachable.add(MAIN)

    with override_settings(BITTENSOR_NETWORK=MAIN, BITTENSOR_FALLBACK_ENDPOINTS=fallback_endpoints):
        scheduler = task_scheduler_factory()

    with pytest.raises(bittensor.RpcConnectionError, match="connection to wss://main.example:443 refused"):
        scheduler.bittensor_client.get_block()
    assert chain.connections == [MAIN]


@pytest.mark.django_db
def test_a_head_read_stops_waiting_after_the_rpc_timeout(chain):
    chain.silent.add(MAIN)

    with override_settings(BITTENSOR_NETWORK=MAIN, BLOCK_DUMPER_RPC_TIMEOUT=0.3):
        scheduler = task_scheduler_factory()

    started = time.monotonic()
    with pytest.raises(TimeoutError, match="did not finish the read within 0.3 s"):
        scheduler.bittensor_client.get_block()
    assert time.monotonic() - started < 2


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("setting", "value", "message"),
    [
        ("BITTENSOR_FALLBACK_ENDPOINTS", BACKUP, "BITTENSOR_FALLBACK_ENDPOINTS must be a list of endpoint URLs"),
        ("BITTENSOR_FALLBACK_ENDPOINTS", [BACKUP, 1], "BITTENSOR_FALLBACK_ENDPOINTS must be a list of endpoint URLs"),
        ("BITTENSOR_FALLBACK_ENDPOINTS", ["test"], "must hold ws:// or wss:// URLs, got 'test'"),
        ("BITTENSOR_FALLBACK_ENDPOINTS", [f" {BACKUP}"], "must hold ws:// or wss:// URLs, got ' wss://"),
        ("BITTENSOR_FALLBACK_ENDPOINTS", ["https://backup.example"], "must hold ws:// or wss:// URLs"),
        ("BITTENSOR_NETWORK", "fineny", "Unknown network 'fineny'"),
        ("BLOCK_DUMPER_RPC_TIMEOUT", 0, "BLOCK_DUMPER_RPC_TIMEOUT must be a positive number of seconds"),
        ("BLOCK_DUMPER_RPC_TIMEOUT", "10", "BLOCK_DUMPER_RPC_TIMEOUT must be a positive number of seconds"),
        (
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS",
            -1,
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS must be a non-negative integer or None",
        ),
        (
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS",
            True,
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS must be a non-negative integer or None",
        ),
        (
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS",
            "10",
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS must be a non-negative integer or None",
        ),
        (
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS",
            1.5,
            "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS must be a non-negative integer or None",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            0,
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            -5,
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            True,
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            "36",
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            float("nan"),
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
        (
            "BLOCK_DUMPER_HEAD_STALL_SECONDS",
            float("inf"),
            "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds",
        ),
    ],
)
def test_factory_rejects_invalid_chain_settings(setting, value, message):
    with override_settings(**{setting: value}), pytest.raises(ValueError, match=message):
        task_scheduler_factory()


@pytest.mark.django_db
def test_factory_uses_three_times_longest_registered_dumper_block_time():
    BlockDumper(Celery("fast_app"), block_time_seconds=10)
    BlockDumper(Celery("slow_app"), block_time_seconds=45)

    scheduler = task_scheduler_factory()

    assert scheduler.bittensor_client._latest_watch is not None
    assert scheduler.bittensor_client._finalized_watch is not None
    assert scheduler.bittensor_client._latest_watch.stall_seconds == 135.0
    assert scheduler.bittensor_client._finalized_watch.stall_seconds == 135.0


@pytest.mark.parametrize("bad_block_time", [float("nan"), float("inf"), 0, -1])
def test_block_dumper_rejects_non_finite_or_non_positive_block_time(bad_block_time):
    with pytest.raises(ValueError, match="block_time_seconds must be a positive number"):
        BlockDumper(Celery("bad_app"), block_time_seconds=bad_block_time)


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("max_lag", "expected_head", "expected_connections"),
    [(None, 1000, [MAIN]), (0, 1001, [MAIN, BACKUP])],
    ids=["disabled", "zero"],
)
def test_factory_accepts_none_and_zero_max_endpoint_lag_blocks(chain, max_lag, expected_head, expected_connections):
    chain.heads[MAIN] = 1000
    chain.head = 1001
    with override_settings(
        BITTENSOR_NETWORK=MAIN,
        BITTENSOR_FALLBACK_ENDPOINTS=[BACKUP],
        BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS=max_lag,
        BLOCK_DUMPER_HEAD_STALL_SECONDS=0.05,
    ):
        scheduler = task_scheduler_factory()

    assert scheduler.bittensor_client.get_block() == 1000
    time.sleep(0.06)
    assert scheduler.bittensor_client.get_block() == expected_head
    assert chain.connections == expected_connections


@pytest.mark.django_db
def test_factory_uses_the_default_stuck_task_sweep_settings():
    scheduler = task_scheduler_factory()

    assert scheduler.stale_task_timeout == 1800
    assert scheduler.stale_task_sweep_interval == 60
    assert scheduler.stale_task_batch_size == 200


@pytest.mark.django_db
def test_factory_reads_the_stuck_task_sweep_settings():
    with override_settings(
        BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS=3600,
        BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS=15.5,
        BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE=25,
    ):
        scheduler = task_scheduler_factory()

    assert scheduler.stale_task_timeout == 3600
    assert scheduler.stale_task_sweep_interval == 15.5
    assert scheduler.stale_task_batch_size == 25


@pytest.mark.django_db
def test_factory_accepts_none_to_disable_the_sweep():
    with override_settings(BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS=None):
        scheduler = task_scheduler_factory()

    assert scheduler.stale_task_timeout is None


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("setting", "value", "message"),
    [
        (
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS",
            0,
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS must be a positive number or None",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS",
            "30",
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS must be a positive number or None",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS",
            True,
            "BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS must be a positive number or None",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS",
            -1,
            "BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS must be a positive number",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS",
            None,
            "BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS must be a positive number",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE",
            0,
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE must be a positive integer",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE",
            2.5,
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE must be a positive integer",
        ),
        (
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE",
            True,
            "BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE must be a positive integer",
        ),
    ],
)
def test_factory_rejects_invalid_stuck_task_sweep_settings(setting, value, message):
    with override_settings(**{setting: value}), pytest.raises(ValueError, match=message):
        task_scheduler_factory()
