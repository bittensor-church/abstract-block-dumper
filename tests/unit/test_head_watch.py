import math

import pytest

from abstract_block_dumper.v1.endpoints import (
    HEAD_COMPARE_INTERVAL_SECONDS,
    HEAD_STALL_SECONDS,
    MAX_HEAD_LAG_BLOCKS,
    EndpointPool,
    HeadWatch,
)

MAIN = "wss://main.example:443"
BACKUP_1 = "wss://backup-1.example:443"
BACKUP_2 = "wss://backup-2.example:443"


@pytest.fixture
def endpoints():
    return EndpointPool("chain", [MAIN, BACKUP_1, BACKUP_2]).endpoints


def test_default_thresholds_and_read_only_properties():
    watch = HeadWatch()

    assert MAX_HEAD_LAG_BLOCKS == 10
    assert watch.max_lag_blocks == MAX_HEAD_LAG_BLOCKS
    assert watch.stall_seconds == HEAD_STALL_SECONDS
    assert watch.compare_interval == HEAD_COMPARE_INTERVAL_SECONDS
    assert watch.first_cooldown == 60.0
    assert watch.max_cooldown == 600.0

    for attr in ("max_lag_blocks", "stall_seconds", "compare_interval", "first_cooldown", "max_cooldown"):
        with pytest.raises(AttributeError):
            setattr(watch, attr, 1)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"max_lag_blocks": -1}, "max_lag_blocks must be a non-negative integer"),
        ({"max_lag_blocks": True}, "max_lag_blocks must be a non-negative integer"),
        ({"max_lag_blocks": False}, "max_lag_blocks must be a non-negative integer"),
        ({"max_lag_blocks": 1.5}, "max_lag_blocks must be a non-negative integer"),
        ({"stall_seconds": 0}, "stall_seconds must be a finite positive number"),
        ({"stall_seconds": -1.0}, "stall_seconds must be a finite positive number"),
        ({"stall_seconds": True}, "stall_seconds must be a finite positive number"),
        ({"stall_seconds": float("nan")}, "stall_seconds must be a finite positive number"),
        ({"stall_seconds": float("inf")}, "stall_seconds must be a finite positive number"),
        ({"compare_interval": -0.1}, "compare_interval must be a finite non-negative number"),
        ({"compare_interval": False}, "compare_interval must be a finite non-negative number"),
        ({"compare_interval": float("nan")}, "compare_interval must be a finite non-negative number"),
        ({"compare_interval": float("inf")}, "compare_interval must be a finite non-negative number"),
        ({"first_cooldown": 0}, "first_cooldown must be a finite positive number"),
        ({"first_cooldown": -5}, "first_cooldown must be a finite positive number"),
        ({"first_cooldown": True}, "first_cooldown must be a finite positive number"),
        ({"first_cooldown": float("nan")}, "first_cooldown must be a finite positive number"),
        ({"first_cooldown": float("inf")}, "first_cooldown must be a finite positive number"),
        ({"max_cooldown": 0}, "max_cooldown must be a finite number >= first_cooldown"),
        ({"max_cooldown": -5}, "max_cooldown must be a finite number >= first_cooldown"),
        ({"max_cooldown": True}, "max_cooldown must be a finite number >= first_cooldown"),
        ({"max_cooldown": float("nan")}, "max_cooldown must be a finite number >= first_cooldown"),
        ({"max_cooldown": float("inf")}, "max_cooldown must be a finite number >= first_cooldown"),
        ({"first_cooldown": 100.0, "max_cooldown": 50.0}, "max_cooldown must be a finite number >= first_cooldown"),
    ],
)
def test_constructor_rejects_invalid_thresholds(kwargs, message):
    with pytest.raises(ValueError, match=message):
        HeadWatch(**kwargs)


@pytest.mark.parametrize("bad_head", [-1, True, False, 1.5])
def test_observe_compare_and_returned_reject_invalid_head(endpoints, bad_head):
    main, backup, _ = endpoints
    watch = HeadWatch()

    with pytest.raises(ValueError, match="head must be a non-negative integer"):
        watch.observe(main, bad_head, 0.0)
    with pytest.raises(ValueError, match="head must be a non-negative integer"):
        watch.compare({main: 1000, backup: bad_head}, 40.0)
    with pytest.raises(ValueError, match="head must be a non-negative integer"):
        watch.compare({main: bad_head}, 40.0)
    with pytest.raises(ValueError, match="head must be a non-negative integer"):
        watch.returned(bad_head)
    assert not watch.is_suspect(main)
    assert watch.observe(main, 1000, 0.0) is False


def test_is_suspect_and_reset_track_and_clear_watch_state(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    assert not watch.is_suspect(main)

    watch.observe(main, 1000, 0.0)
    assert not watch.is_suspect(main)

    # Stalled main becomes suspect.
    assert watch.observe(main, 1000, 36.0)
    assert watch.is_suspect(main)

    # Behind main remains suspect; backup is not.
    assert watch.compare({main: 1000, backup: 1050}, 36.0) == [main]
    assert watch.is_suspect(main)
    assert not watch.is_suspect(backup)
    watch.returned(1050)

    # A rising head that is no longer lagging clears suspect and lag state.
    assert not watch.observe(main, 1051, 96.0)
    assert not watch.is_suspect(main)
    assert watch.lag_state(main) == (0, -math.inf)

    # Reset clears seen heads, lag state, suspects, highest returned, and compared_at.
    assert watch.compare({main: 1000, backup: 1050}, 100.0) == [main]
    watch.returned(1050)
    assert watch.is_suspect(main)
    watch.reset()
    assert not watch.is_suspect(main)
    assert watch.lag_state(main) == (0, -math.inf)
    assert watch.cooldowns() == {}
    assert not watch.observe(main, 100, 101.0)
    assert watch.observe(main, 100, 137.0)


def test_a_head_that_keeps_rising_asks_for_no_comparison(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()

    assert [watch.observe(main, 1000 + second // 12, float(second)) for second in range(0, 600, 5)] == [False] * 120


def test_a_head_that_stands_still_for_thirty_six_seconds_asks_for_a_comparison(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.observe(main, 1000, 0.0)

    assert not watch.observe(main, 1000, 35.9)
    assert watch.observe(main, 1000, 36.0)


def test_a_head_that_fell_back_has_not_risen(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.observe(main, 1000, 0.0)
    watch.observe(main, 990, 12.0)

    assert not watch.observe(main, 1000, 24.0)
    assert watch.observe(main, 1000, 36.0)
    assert not watch.observe(main, 1001, 37.0)


def test_a_head_more_than_ten_blocks_below_a_returned_head_asks_for_a_comparison(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.observe(backup, 1020, 0.0)
    watch.returned(1020)

    assert not watch.observe(main, 1010, 1.0)
    assert watch.observe(main, 1009, 2.0)


def test_a_lower_head_returned_later_keeps_the_highest_one(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.returned(1020)
    watch.returned(1000)

    assert not watch.observe(main, 1010, 0.0)
    assert watch.observe(main, 1009, 0.0)


def test_comparisons_are_at_least_thirty_seconds_apart(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.observe(main, 1000, 0.0)
    assert watch.observe(main, 1000, 40.0)
    assert watch.compare({main: 1000, backup: 1000}, 40.0) == []

    assert not watch.observe(main, 1000, 69.9)
    assert watch.observe(main, 1000, 70.0)


def test_a_reason_without_a_comparison_asks_again_at_once(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.observe(main, 1000, 0.0)

    assert watch.observe(main, 1000, 40.0)
    assert watch.observe(main, 1000, 41.0)


def test_empty_compare_raises_without_updating_last_compared_time(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.observe(main, 1000, 0.0)

    with pytest.raises(ValueError, match="heads must not be empty"):
        watch.compare({}, 40.0)

    assert watch.observe(main, 1000, 41.0)


@pytest.mark.parametrize(
    ("heads", "behind"),
    [
        ([1000, 1000, 1000], []),
        ([1000, 1010, 1005], []),
        ([1000, 1011, 1005], ["main"]),
        ([1000, 1000, 1100], ["main", "backup-1"]),
        ([1100, 1000, 1090], ["backup-1"]),
    ],
)
def test_an_endpoint_more_than_ten_blocks_below_the_highest_head_is_behind(endpoints, heads, behind):
    watch = HeadWatch()

    assert [endpoint.role for endpoint in watch.compare(dict(zip(endpoints, heads, strict=True)), 0.0)] == behind


@pytest.mark.parametrize(
    ("max_lag", "main_head", "backup_head", "expected"),
    [
        (0, 1000, 1001, ["main"]),
        (0, 1000, 1000, []),
        (2, 1000, 1002, []),
        (2, 1000, 1003, ["main"]),
        (10, 1000, 1010, []),
        (10, 1000, 1011, ["main"]),
    ],
)
def test_the_lag_an_endpoint_may_have_is_a_choice(endpoints, max_lag, main_head, backup_head, expected):
    main, backup, _ = endpoints
    watch = HeadWatch(max_lag_blocks=max_lag)

    assert [endpoint.role for endpoint in watch.compare({main: main_head, backup: backup_head}, 0.0)] == expected


def test_single_endpoint_compare_does_not_update_compared_at_or_clear_lag(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.compare({main: 1000, backup: 1050}, 10.0)
    assert watch.lag_state(main) == (1, 70.0)

    assert watch.compare({main: 1000}, 45.0) == []
    assert watch.lag_state(main) == (1, 70.0)
    assert watch.cooldowns() == {main: 70.0}
    # `_compared_at` stayed at 10.0, so at 46.0 (36 s stalled) a suspect observe triggers a comparison.
    assert watch.observe(main, 1000, 46.0)


def test_lag_cooldowns_double_exponentially_up_to_max_cooldown(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    assert watch.lag_state(main) == (0, -math.inf)
    assert watch.cooldowns() == {}

    now = 0.0
    for expected_count, cooldown in enumerate([60.0, 120.0, 240.0, 480.0, 600.0, 600.0], start=1):
        behind = watch.compare({main: 1000, backup: 1050}, now)
        assert behind == [main]
        assert watch.lag_state(main) == (expected_count, now + cooldown)
        assert watch.cooldowns() == {main: now + cooldown}
        now += cooldown

    # Once main catches up in a comparison, its lag state clears.
    assert watch.compare({main: 1050, backup: 1050}, now) == []
    assert watch.lag_state(main) == (0, -math.inf)
    assert watch.cooldowns() == {}


def test_prior_failures_seed_the_first_lag_cooldown(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()

    # 1 prior failure -> first lag counts as 2nd consecutive failure -> 120s cooldown.
    assert watch.compare({main: 1000, backup: 1050}, 10.0, prior_failures={main: 1}) == [main]
    assert watch.lag_state(main) == (2, 130.0)
    assert watch.cooldowns() == {main: 130.0}

    # Next lag increments behind_in_a_row from 2 to 3 even if prior_failures is smaller.
    assert watch.compare({main: 1000, backup: 1050}, 130.0, prior_failures={main: 0}) == [main]
    assert watch.lag_state(main) == (3, 370.0)


def test_complete_comparison_lowers_high_water_marks_after_reorg_or_chain_reset(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.observe(main, 2000, 0.0)
    watch.observe(backup, 2000, 0.0)
    watch.returned(2000)

    # Incomplete comparison leaves `_highest_returned` at 2000.
    assert watch.compare({main: 500, backup: 500}, 40.0, complete=False) == []
    assert watch.observe(main, 501, 70.0)

    # Complete comparison lowers `_highest_returned` and `_seen` to the new lower head.
    assert watch.compare({main: 500, backup: 500}, 70.0, complete=True) == []
    assert not watch.observe(main, 501, 100.0)
    assert not watch.observe(main, 502, 105.0)
    assert not watch.observe(backup, 500, 100.0)


def test_non_suspect_observe_clears_lag_state(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.compare({main: 1000, backup: 1050}, 0.0)
    assert watch.lag_state(main) == (1, 60.0)

    # Observing a head above `_highest_returned` (not yet set) that keeps rising is not suspect.
    assert not watch.observe(main, 1060, 60.0)
    assert watch.lag_state(main) == (0, -math.inf)
    assert watch.cooldowns() == {}


def test_a_comparison_records_the_heads_it_was_given(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.compare({main: 1000, backup: 1000}, 0.0)

    assert watch.observe(backup, 1000, 36.0)
    assert not watch.observe(main, 1001, 36.0)
