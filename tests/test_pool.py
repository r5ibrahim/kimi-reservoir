"""Pool manager: active set scaling, slots, status machine, leases, kill switch, health."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from conftest import add_accounts
from reservoir.adapters.base import AdapterError, HealthResult, NeedsLogin, PlanInactive, UsageLimited
from reservoir.db import Account, session_scope
from reservoir.db.models import utcnow
from reservoir.pool import leases as L
from reservoir.pool.manager import KilledError
from reservoir.pool.scheduling import NoCapacity


async def row(label: str) -> Account:
    async with session_scope() as s:
        return (await s.execute(select(Account).where(Account.label == label))).scalar_one()


async def wait_until(pred, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not pred():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


async def test_start_wakes_target_n(pool, script):
    await add_accounts(5)
    await pool.start(background=False)
    assert len(pool.live) == 2
    assert sorted(script.started) == ["acct-01", "acct-02"]
    assert (await row("acct-01")).is_live and (await row("acct-01")).status == "active"
    assert (await row("acct-03")).status == "idle" and not (await row("acct-03")).is_live


async def test_scale_up_and_down_at_runtime(pool, script):
    await add_accounts(5)
    await pool.start(background=False)
    await pool.set_target(4)
    await pool.reconcile()
    assert len(pool.live) == 4
    await pool.set_target(1)
    await pool.reconcile()
    await wait_until(lambda: len(pool.live) == 1)
    assert len(script.closed) == 3


async def test_scale_down_lets_inflight_turn_finish(pool):
    await add_accounts(2)
    await pool.start(background=False)
    async with pool.acquire(kind="browser", strategy="lru") as la:
        await pool.set_target(0)
        await pool.reconcile()
        await asyncio.sleep(0.05)
        assert la.id in pool.live and pool.live[la.id].draining  # still open while busy
    await wait_until(lambda: la.id not in pool.live)


async def test_one_inflight_turn_per_account(pool, settings):
    await add_accounts(1)
    settings.active_n = 1
    pool.targets["browser"] = 1
    await pool.set_target(1)
    await pool.start(background=False)
    async with pool.acquire(kind="browser", strategy="lru"):
        with pytest.raises(NoCapacity):
            async with pool.acquire(kind="browser", strategy="lru", timeout=0.2):
                pass


async def test_waiting_request_gets_released_slot(pool):
    await add_accounts(1)
    await pool.set_target(1)
    await pool.start(background=False)
    order = []

    async def second():
        async with pool.acquire(kind="browser", strategy="lru", timeout=2):
            order.append("second")

    async with pool.acquire(kind="browser", strategy="lru"):
        t = asyncio.create_task(second())
        await asyncio.sleep(0.1)
        order.append("first-done")
    await t
    assert order == ["first-done", "second"]


async def test_new_accounts_picked_up_without_restart(pool):
    await add_accounts(1)
    await pool.start(background=False)
    assert len(pool.live) == 1
    await add_accounts(3, prefix="late-")  # e.g. `pool add` from another process
    await pool.reconcile()
    assert len(pool.live) == 2


async def test_needs_login_takes_account_out_and_notifies(pool, notifier):
    ids = await add_accounts(3)
    await pool.start(background=False)
    await pool.record_failure(ids[0], NeedsLogin("logged out"))
    await wait_until(lambda: ids[0] not in pool.live)
    r = await row("acct-01")
    assert r.status == "needs_login" and r.last_needs_login_at is not None
    assert any(k == "needs_login" for k, _ in notifier.sent)
    await pool.reconcile()  # replacement is woken
    assert len(pool.live) == 2 and ids[0] not in pool.live


async def test_usage_limit_with_reset_time(pool):
    ids = await add_accounts(1)
    await pool.start(background=False)
    reset = utcnow() + timedelta(hours=2)
    await pool.record_failure(ids[0], UsageLimited("limit", reset_at=reset))
    r = await row("acct-01")
    assert r.status == "cooling_down"
    assert abs((r.cooldown_until.replace(tzinfo=UTC) - reset).total_seconds()) < 1


async def test_usage_limit_without_time_uses_backoff_then_expires(pool, settings):
    ids = await add_accounts(1)
    await pool.start(background=False)
    before = utcnow()
    await pool.record_failure(ids[0], UsageLimited("limit"))
    r = await row("acct-01")
    assert r.status == "cooling_down" and r.cooldown_strikes == 1
    delta = (r.cooldown_until.replace(tzinfo=UTC) - before).total_seconds()
    assert settings.cooldown_base_s - 2 <= delta <= settings.cooldown_base_s + 2
    # second strike doubles
    await pool.record_failure(ids[0], UsageLimited("limit"))
    r = await row("acct-01")
    assert (r.cooldown_until.replace(tzinfo=UTC) - before).total_seconds() >= settings.cooldown_base_s * 2 - 2
    # expire it
    async with session_scope() as s:
        a = await s.get(Account, ids[0])
        a.cooldown_until = utcnow() - timedelta(seconds=1)
    await pool.reconcile()
    assert (await row("acct-01")).status in ("idle", "active")


async def test_plan_inactive_disables(pool):
    ids = await add_accounts(1)
    await pool.start(background=False)
    await pool.record_failure(ids[0], PlanInactive("402"))
    assert (await row("acct-01")).status == "disabled"


async def test_circuit_breaker_after_consecutive_errors(pool):
    ids = await add_accounts(1)
    await pool.start(background=False)
    for _ in range(3):
        await pool.record_failure(ids[0], AdapterError("boom"))
    r = await row("acct-01")
    assert r.status == "cooling_down" and "circuit" in r.status_reason
    await pool.record_success(ids[0])
    assert (await row("acct-01")).consecutive_errors == 0


async def test_wake_failure_marks_needs_login(pool, script):
    await add_accounts(2)
    script.start_errors["acct-01"] = NeedsLogin("login wall")
    await pool.set_target(1)
    await pool.start(background=False)
    assert (await row("acct-01")).status == "needs_login"
    await pool.reconcile()
    assert [la.label for la in pool.live.values()] == ["acct-02"]


async def test_success_counts_usage(pool):
    ids = await add_accounts(1)
    await pool.start(background=False)
    await pool.record_success(ids[0])
    await pool.record_success(ids[0])
    r = await row("acct-01")
    assert r.msgs_today == 2 and r.msgs_month == 2 and r.last_used_at is not None


# ------------------------------------------------------------------ leases


async def test_lease_is_exclusive_and_expires(pool):
    await add_accounts(3)
    await pool.set_target(3)
    await pool.start(background=False)
    lease = await pool.lease(2, ttl_s=3600, holder="job-1")
    leased = set(lease["account_ids"])
    assert len(leased) == 2
    # unleased traffic can only use the remaining account
    async with pool.acquire(kind="browser", strategy="lru") as la:
        assert la.id not in leased
        with pytest.raises(NoCapacity):
            async with pool.acquire(kind="browser", strategy="lru", timeout=0.1):
                pass
    # the lease holder gets its own accounts only
    async with pool.acquire(kind="browser", strategy="lru", lease_id=lease["id"]) as la:
        assert la.id in leased
    # a second lease cannot take already-leased accounts
    with pytest.raises(NoCapacity):
        await pool.lease(2, ttl_s=60)
    # expiry (job died) frees them
    expired = await L.expire_leases(utcnow() + timedelta(hours=2))
    assert expired == [lease["id"]]
    await pool.refresh_views()
    assert pool.candidates("browser", None, utcnow()).__len__() == 3


async def test_lease_renew_and_release(pool):
    await add_accounts(2)
    await pool.start(background=False)
    lease = await pool.lease(1, ttl_s=60)
    exp = await L.renew_lease(lease["id"], 7200)
    assert exp > utcnow() + timedelta(hours=1)
    assert await L.release_lease(lease["id"])
    assert not await L.release_lease(lease["id"])
    with pytest.raises(KeyError):
        await L.renew_lease(lease["id"], 60)
    assert await L.active_lease_map() == {}


# ------------------------------------------------------------------ kill switch


async def test_kill_switch_cancels_inflight_and_closes_everything(pool, script):
    await add_accounts(2)
    await pool.start(background=False)

    async def turn():
        async with pool.acquire(kind="browser", strategy="lru"):
            await asyncio.Event().wait()

    t = asyncio.create_task(turn())
    pool.track(t)
    await asyncio.sleep(0.05)
    await pool.kill("test")
    with pytest.raises(asyncio.CancelledError):
        await t
    assert pool.live == {}
    with pytest.raises(KilledError):
        async with pool.acquire(kind="browser", strategy="lru"):
            pass
    await pool.reconcile()  # stays dead
    assert pool.live == {}
    await pool.resume()
    await pool.reconcile()
    assert len(pool.live) == 2


async def test_kill_file_engages_switch(pool, settings):
    await add_accounts(1)
    await pool.start(background=False)
    settings.kill_file.write_text("panic")
    await pool.reconcile()
    assert pool.killed and pool.live == {}
    settings.kill_file.unlink()
    await pool.reconcile()
    assert not pool.killed


async def test_kill_flag_survives_restart(pool, settings, deps, notifier):
    from reservoir.pool.manager import Pool

    await add_accounts(1)
    await pool.start(background=False)
    await pool.kill("persisted")
    await pool.stop()
    p2 = Pool(settings, deps, notifier)
    await p2.start(background=False)
    try:
        assert p2.killed and p2.live == {}
    finally:
        await p2.stop()


# ------------------------------------------------------------------ health


async def test_health_check_dormant_account_marks_needs_login(pool, script, notifier):
    ids = await add_accounts(3)
    await pool.set_target(0)
    await pool.start(background=False)
    script.health["acct-02"] = HealthResult(False, "needs_login", "logged out")
    res = await pool.check_account(ids[1])
    assert res.status == "needs_login"
    r = await row("acct-02")
    assert r.status == "needs_login" and r.last_health_ok is False and r.last_health_check is not None
    assert notifier.sent and notifier.sent[-1][0] == "needs_login"


async def test_snapshot_shape(pool):
    await add_accounts(3)
    await pool.start(background=False)
    snap = await pool.snapshot()
    assert snap["total"] == 3 and snap["live"] == 2 and snap["routable"] == 3
    a = snap["accounts"][0]
    for key in ("status", "current_task", "msgs_today", "cooldown_until", "last_error", "last_needs_login_at", "live"):
        assert key in a


async def test_capacity_alerts(pool, settings, notifier):
    settings.low_capacity_threshold = 5
    await add_accounts(2)
    await pool.start(background=False)
    assert any(k == "low_capacity" for k, _ in notifier.sent)


def test_cooldown_datetime_helpers():
    assert datetime.now(UTC) < utcnow() + timedelta(seconds=1)


async def test_idle_browser_contexts_are_recycled(pool, settings, script):
    await add_accounts(1)
    await pool.start(background=False)
    la = next(iter(pool.live.values()))
    settings.recycle_after_s = 1
    la.since -= 10
    await pool.reconcile()
    await wait_until(lambda: la.id not in pool.live)
    await pool.reconcile()
    assert la.id in pool.live and script.started.count("acct-01") == 2
