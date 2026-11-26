"""Pure scheduler unit tests: strategies, active-set planning, lease allocation, backoff."""

from datetime import UTC, datetime, timedelta

import pytest

from reservoir.pool.scheduling import (
    AccountView,
    NoCapacity,
    Strategy,
    allocate_lease,
    backoff_until,
    choose,
    plan_scale,
    routable,
)

NOW = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)


def v(i, **kw):
    return AccountView(id=i, label=f"a{i}", **kw)


class TestChoose:
    def test_lru_prefers_never_used_then_oldest(self):
        cands = [v(1, last_used_at=NOW), v(2, last_used_at=NOW - timedelta(hours=1)), v(3)]
        assert choose(cands, Strategy.LRU).id == 3
        assert choose(cands[:2], Strategy.LRU).id == 2

    def test_skips_busy_accounts(self):
        cands = [v(1, inflight=1), v(2, inflight=0, last_used_at=NOW)]
        assert choose(cands, Strategy.LRU).id == 2
        assert choose([v(1, inflight=1)], Strategy.LRU) is None

    def test_max_inflight_override(self):
        assert choose([v(1, inflight=1, max_inflight=2)], Strategy.LRU).id == 1

    def test_sticky_uses_sticky_when_free_else_falls_back(self):
        cands = [v(1), v(2, last_used_at=NOW)]
        assert choose(cands, Strategy.STICKY, sticky_id=2).id == 2
        cands[1].inflight = 1
        assert choose(cands, Strategy.STICKY, sticky_id=2).id == 1

    def test_exclude(self):
        assert choose([v(1), v(2)], Strategy.LRU, exclude={1}).id == 2

    def test_least_loaded(self):
        cands = [v(1, msgs_today=9, max_inflight=2, inflight=1), v(2, msgs_today=50), v(3, msgs_today=3)]
        assert choose(cands, Strategy.LEAST_LOADED).id == 3

    def test_most_remaining(self):
        cands = [v(1, remaining_ratio=0.2), v(2, remaining_ratio=0.9), v(3)]
        assert choose(cands, Strategy.MOST_REMAINING).id == 2

    def test_unknown_strategy(self):
        with pytest.raises(ValueError):
            choose([v(1)], "random")


class TestRoutable:
    def test_status_and_cooldown(self):
        assert routable(v(1, status="idle"), NOW)
        assert not routable(v(1, status="needs_login"), NOW)
        assert not routable(v(1, status="disabled"), NOW)
        assert not routable(v(1, status="idle", cooldown_until=NOW + timedelta(minutes=1)), NOW)
        assert not routable(v(1, draining=True), NOW)

    def test_leases_are_exclusive(self):
        leased = v(1, leased_by="L1")
        assert not routable(leased, NOW)
        assert routable(leased, NOW, "L1")
        assert not routable(leased, NOW, "L2")
        assert not routable(v(2), NOW, "L1")  # a lease holder only uses its own accounts


class TestPlanScale:
    def test_scale_up_wakes_healthiest_idle(self):
        accts = [
            v(1, is_live=True, status="active"),
            v(2, consecutive_errors=3),
            v(3, remaining_ratio=0.9),
            v(4, remaining_ratio=0.1),
            v(5, status="needs_login"),
            v(6, status="cooling_down", cooldown_until=NOW + timedelta(hours=1)),
        ]
        wake, sleep = plan_scale(accts, 3, NOW)
        assert wake == [3, 4]
        assert sleep == []

    def test_scale_down_prefers_idle_unleased_then_least_healthy(self):
        accts = [
            v(1, is_live=True, status="active", inflight=1),
            v(2, is_live=True, status="active", consecutive_errors=2),
            v(3, is_live=True, status="active"),
            v(4, is_live=True, status="active", leased_by="L"),
        ]
        wake, sleep = plan_scale(accts, 2, NOW)
        assert wake == []
        assert sleep == [2, 3]

    def test_ineligible_live_accounts_always_sleep(self):
        accts = [v(1, is_live=True, status="needs_login"), v(2, is_live=True, status="active"), v(3)]
        wake, sleep = plan_scale(accts, 2, NOW)
        assert 1 in sleep and wake == [3]

    def test_leased_accounts_get_priority_to_wake(self):
        accts = [v(1, remaining_ratio=1.0), v(2, remaining_ratio=0.0, leased_by="L")]
        wake, _ = plan_scale(accts, 1, NOW)
        assert wake == [2]

    def test_zero_target_sleeps_everything(self):
        accts = [v(1, is_live=True, status="active"), v(2, is_live=True, status="active")]
        assert sorted(plan_scale(accts, 0, NOW)[1]) == [1, 2]

    def test_expired_cooldown_is_eligible(self):
        accts = [v(1, status="cooling_down", cooldown_until=NOW - timedelta(seconds=1))]
        # the reconcile loop flips it to idle first; plan_scale alone does not wake cooling accounts
        assert plan_scale(accts, 1, NOW)[0] == []


class TestLeaseAllocation:
    def test_prefers_live_and_healthy(self):
        accts = [v(1), v(2, is_live=True, status="active"), v(3, consecutive_errors=5), v(4, leased_by="X")]
        assert allocate_lease(accts, 2, NOW) == [2, 1]

    def test_insufficient(self):
        with pytest.raises(NoCapacity):
            allocate_lease([v(1), v(2, status="disabled")], 2, NOW)

    def test_bad_k(self):
        with pytest.raises(ValueError):
            allocate_lease([v(1)], 0, NOW)


def test_backoff_doubles_and_caps():
    assert backoff_until(0, 60, 3600, NOW) == NOW + timedelta(seconds=60)
    assert backoff_until(2, 60, 3600, NOW) == NOW + timedelta(seconds=240)
    assert backoff_until(20, 60, 3600, NOW) == NOW + timedelta(seconds=3600)
