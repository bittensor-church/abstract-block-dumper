import pytest

from abstract_block_dumper.v1.endpoints import EndpointPool, HeadWatch

MAIN = "wss://main.example:443"
BACKUP_1 = "wss://backup-1.example:443"
BACKUP_2 = "wss://backup-2.example:443"


@pytest.fixture
def endpoints():
    return EndpointPool("chain", [MAIN, BACKUP_1, BACKUP_2]).endpoints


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


def test_a_head_more_than_two_blocks_below_a_returned_head_asks_for_a_comparison(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.observe(backup, 1010, 0.0)
    watch.returned(1010)

    assert not watch.observe(main, 1008, 1.0)
    assert watch.observe(main, 1007, 2.0)


def test_a_lower_head_returned_later_keeps_the_highest_one(endpoints):
    main, *_ = endpoints
    watch = HeadWatch()
    watch.returned(1010)
    watch.returned(1000)

    assert watch.observe(main, 1007, 0.0)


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


@pytest.mark.parametrize(
    ("heads", "behind"),
    [
        ([1000, 1000, 1000], []),
        ([1000, 1002, 1001], []),
        ([1000, 1003, 1001], ["main"]),
        ([1000, 1000, 1100], ["main", "backup-1"]),
        ([1100, 1000, 1098], ["backup-1"]),
    ],
)
def test_an_endpoint_more_than_two_blocks_below_the_highest_head_is_behind(endpoints, heads, behind):
    watch = HeadWatch()

    assert [endpoint.role for endpoint in watch.compare(dict(zip(endpoints, heads, strict=True)), 0.0)] == behind


def test_a_comparison_of_one_endpoint_puts_it_behind_nothing(endpoints):
    main, *_ = endpoints

    assert HeadWatch().compare({main: 1000}, 0.0) == []


def test_the_lag_an_endpoint_may_have_is_a_choice(endpoints):
    main, backup, _ = endpoints

    assert HeadWatch(max_lag_blocks=0).compare({main: 1000, backup: 1001}, 0.0) == [main]
    assert HeadWatch(max_lag_blocks=10).compare({main: 1000, backup: 1010}, 0.0) == []
    with pytest.raises(ValueError, match="max_lag_blocks must not be negative"):
        HeadWatch(max_lag_blocks=-1)


def test_a_comparison_records_the_heads_it_was_given(endpoints):
    main, backup, _ = endpoints
    watch = HeadWatch()
    watch.compare({main: 1000, backup: 1000}, 0.0)

    assert watch.observe(backup, 1000, 36.0)
    assert not watch.observe(main, 1001, 36.0)
