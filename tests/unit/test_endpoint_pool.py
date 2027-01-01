import pytest
import structlog

from abstract_block_dumper.v1.endpoints import EndpointFailure, EndpointPool, redacted_url

MAIN = "wss://main.example:443"
BACKUP_1 = "wss://backup-1.example:443"
BACKUP_2 = "wss://backup-2.example:443"


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def pool(clock) -> EndpointPool:
    return EndpointPool("chain", [MAIN, BACKUP_1, BACKUP_2], monotonic=clock)


def _order(pool: EndpointPool) -> list[str]:
    return [endpoint.role for endpoint in pool.attempt_order()]


def _endpoint(pool: EndpointPool, role: str):
    return next(endpoint for endpoint in pool.endpoints if endpoint.role == role)


def test_endpoints_are_named_by_their_position():
    pool = EndpointPool("chain", [MAIN, BACKUP_1, MAIN])

    assert [(endpoint.role, endpoint.url) for endpoint in pool.endpoints] == [("main", MAIN), ("backup-1", BACKUP_1)]


def test_a_pool_needs_an_endpoint():
    with pytest.raises(ValueError, match="Endpoint pool 'chain' needs at least one endpoint"):
        EndpointPool("chain", [])


def test_a_healthy_pool_reads_from_the_main_endpoint_first(pool):
    assert _order(pool) == ["main", "backup-1", "backup-2"]


def test_a_failed_endpoint_goes_last_until_its_cooldown_ends(pool, clock):
    pool.failed(_endpoint(pool, "main"), EndpointFailure.TIMEOUT)

    clock.now = 59.9
    assert _order(pool) == ["backup-1", "backup-2", "main"]
    clock.now = 60.0
    assert _order(pool) == ["main", "backup-1", "backup-2"]


def test_only_endpoints_out_of_cooldown_are_ready(pool, clock):
    pool.failed(_endpoint(pool, "backup-1"), EndpointFailure.TIMEOUT)

    assert [endpoint.role for endpoint in pool.ready_endpoints()] == ["main", "backup-2"]
    clock.now = 60.0
    assert [endpoint.role for endpoint in pool.ready_endpoints()] == ["main", "backup-1", "backup-2"]


def test_an_endpoint_behind_the_chain_cools_down_like_one_that_failed(pool, clock):
    main = _endpoint(pool, "main")
    pool.failed(main, EndpointFailure.BEHIND)
    clock.now = 60.0
    pool.failed(main, EndpointFailure.BEHIND)

    assert pool.connect_delay(main) == 0.0
    clock.now = 179.9
    assert _order(pool) == ["backup-1", "backup-2", "main"]
    clock.now = 180.0
    assert _order(pool) == ["main", "backup-1", "backup-2"]


def test_each_failure_in_a_row_doubles_the_cooldown_up_to_ten_minutes(pool, clock):
    main = _endpoint(pool, "main")
    for cooldown in [60.0, 120.0, 240.0, 480.0, 600.0, 600.0]:
        failed_at = clock.now
        pool.failed(main, EndpointFailure.CONNECTION)

        clock.now = failed_at + cooldown - 0.1
        assert _order(pool)[0] == "backup-1"
        clock.now = failed_at + cooldown
        assert _order(pool)[0] == "main"


def test_a_long_run_of_failures_keeps_the_longest_cooldown(pool, clock):
    main = _endpoint(pool, "main")
    for _ in range(2000):
        pool.failed(main, EndpointFailure.CONNECTION)

    clock.now = 599.9
    assert _order(pool)[0] == "backup-1"
    clock.now = 600.0
    assert _order(pool)[0] == "main"


def test_a_finished_read_ends_the_run_of_failures(pool, clock):
    main = _endpoint(pool, "main")
    pool.failed(main, EndpointFailure.TIMEOUT)
    clock.now = 60.0
    pool.failed(main, EndpointFailure.TIMEOUT)
    clock.now = 180.0
    pool.succeeded(main)

    pool.failed(main, EndpointFailure.TIMEOUT)

    clock.now = 239.9
    assert _order(pool)[0] == "backup-1"
    clock.now = 240.0
    assert _order(pool)[0] == "main"


def test_when_every_endpoint_cools_down_the_first_to_recover_leads(pool, clock):
    pool.failed(_endpoint(pool, "main"), EndpointFailure.TIMEOUT)
    pool.failed(_endpoint(pool, "main"), EndpointFailure.TIMEOUT)
    clock.now = 10.0
    pool.failed(_endpoint(pool, "backup-1"), EndpointFailure.TIMEOUT)
    clock.now = 20.0
    pool.failed(_endpoint(pool, "backup-2"), EndpointFailure.TIMEOUT)

    assert _order(pool) == ["backup-1", "backup-2", "main"]


def test_a_refusal_cools_down_for_at_least_its_retry_after(pool, clock):
    backup = _endpoint(pool, "backup-1")
    pool.failed(backup, EndpointFailure.REFUSED, retry_after="90")

    clock.now = 89.9
    assert _order(pool) == ["main", "backup-2", "backup-1"]
    clock.now = 90.0
    assert _order(pool) == ["main", "backup-1", "backup-2"]


def test_a_refusal_holds_back_new_connections_for_up_to_twenty_seconds(pool, clock):
    main, backup = _endpoint(pool, "main"), _endpoint(pool, "backup-1")
    pool.failed(main, EndpointFailure.REFUSED, retry_after="5")
    pool.failed(backup, EndpointFailure.REFUSED, retry_after="3600")

    clock.now = 2.0
    assert [pool.connect_delay(main), pool.connect_delay(backup)] == [3.0, 18.0]


@pytest.mark.parametrize("retry_after", [None, "Wed, 21 Oct 2026 07:28:00 GMT", "-5", "inf"])
def test_a_refusal_without_a_usable_retry_after_waits_ten_seconds(pool, retry_after):
    main = _endpoint(pool, "main")
    pool.failed(main, EndpointFailure.REFUSED, retry_after=retry_after)

    assert pool.connect_delay(main) == 10.0


def test_a_timeout_holds_back_no_connection(pool):
    main = _endpoint(pool, "main")
    pool.failed(main, EndpointFailure.TIMEOUT)

    assert pool.connect_delay(main) == 0.0


def test_a_retry_after_longer_than_the_longest_cooldown_is_cut_to_it(pool, clock):
    pool.failed(_endpoint(pool, "main"), EndpointFailure.REFUSED, retry_after="86400")

    clock.now = 600.0
    assert _order(pool)[0] == "main"


def test_extra_cooldowns_combine_with_transport_cooldowns(pool, clock):
    main, backup_1, backup_2 = pool.endpoints
    pool.failed(main, EndpointFailure.TIMEOUT)  # transport cooldown until 60.0
    extra = {main: 120.0, backup_1: 30.0}

    assert [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=extra)] == [
        "backup-2",
        "backup-1",
        "main",
    ]
    assert [endpoint.role for endpoint in pool.ready_endpoints(extra_cooldowns=extra)] == ["backup-2"]

    clock.now = 30.0
    assert [endpoint.role for endpoint in pool.ready_endpoints(extra_cooldowns=extra)] == ["backup-1", "backup-2"]
    assert [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=extra)] == [
        "backup-1",
        "backup-2",
        "main",
    ]

    # Transport cooldown ending at 60.0 is still shadowed by extra_cooldowns until 120.0.
    clock.now = 60.0
    assert [endpoint.role for endpoint in pool.ready_endpoints(extra_cooldowns=extra)] == ["backup-1", "backup-2"]
    assert [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=extra)] == [
        "backup-1",
        "backup-2",
        "main",
    ]

    clock.now = 120.0
    assert [endpoint.role for endpoint in pool.ready_endpoints(extra_cooldowns=extra)] == [
        "main",
        "backup-1",
        "backup-2",
    ]
    assert [endpoint.role for endpoint in pool.attempt_order(extra_cooldowns=extra)] == [
        "main",
        "backup-1",
        "backup-2",
    ]


def test_consecutive_failures_and_clear_failures(pool, clock):
    main, backup_1, _ = pool.endpoints
    pool.succeeded(backup_1, stream="latest")
    pool.failed(main, EndpointFailure.TIMEOUT)
    pool.failed(main, EndpointFailure.CONNECTION)

    assert pool.consecutive_failures(main) == 2
    assert pool.consecutive_failures(backup_1) == 0
    assert _order(pool) == ["backup-1", "backup-2", "main"]

    pool.clear_failures(main)

    assert pool.consecutive_failures(main) == 0
    assert _order(pool) == ["main", "backup-1", "backup-2"]
    # `_serving` for stream "latest" stayed on backup_1, so succeeding on backup_1 logs no switch.
    with structlog.testing.capture_logs() as logs:
        pool.succeeded(backup_1, stream="latest")
    assert logs == []

    # Switching from backup_1 to main logs previous_endpoint="backup-1".
    with structlog.testing.capture_logs() as logs:
        pool.succeeded(main, stream="latest")
    assert len(logs) == 1
    assert logs[0]["event"] == "Chain reads moved to another endpoint"
    assert logs[0]["endpoint"] == "main"
    assert logs[0]["previous_endpoint"] == "backup-1"


def test_succeeded_tracks_serving_endpoint_per_stream(pool):
    main, backup_1, _ = pool.endpoints
    latest = object()
    finalized = object()

    with structlog.testing.capture_logs() as logs:
        pool.succeeded(main, stream=latest)
        pool.succeeded(backup_1, stream=finalized)
        pool.succeeded(main, stream=latest)
        pool.succeeded(backup_1, stream=finalized)
        pool.succeeded(main, stream=latest)

    assert len(logs) == 1
    assert logs[0]["event"] == "Chain reads moved to another endpoint"
    assert logs[0]["endpoint"] == "backup-1"
    assert logs[0]["previous_endpoint"] is None


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("wss://user:secret@node.example:9944/ws/abc123?key=secret", "wss://node.example:9944"),
        ("wss://node.example/path", "wss://node.example"),
        ("ws://[::1]:9944", "ws://[::1]:9944"),
        ("finney", "finney"),
    ],
)
def test_logged_urls_keep_only_scheme_host_and_port(url, expected):
    assert redacted_url(url) == expected
