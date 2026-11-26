"""Pool manager: active set, per-account slots, status machine, kill switch, health checks.

Single-process owner of all live adapters. The CLI talks to it through the admin API, or
writes the DB directly when the server is down; the reconcile loop picks up DB changes
(new accounts, scale targets, kill flag) within `reconcile_interval_s`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select, update

from ..adapters import ADAPTER_KINDS, AdapterDeps, build_adapter
from ..adapters.base import (
    AccountHandle,
    HealthResult,
    NeedsLogin,
    PlanInactive,
    SessionAdapter,
    UsageLimited,
)
from ..db import Account, AccountStatus, PoolState, as_utc, session_scope
from ..db.models import utcnow
from ..notify import Notifier
from ..settings import Settings
from . import leases as lease_ops
from .scheduling import AccountView, NoCapacity, backoff_until, choose, plan_scale, routable

log = logging.getLogger(__name__)

CIRCUIT_BREAKER_ERRORS = 3


class KilledError(RuntimeError):
    """Kill switch is engaged: no automation runs."""


@dataclass
class LiveAccount:
    id: int
    label: str
    kind: str
    adapter: SessionAdapter
    max_inflight: int = 1
    inflight: int = 0
    draining: bool = False
    current_task: str = ""
    since: float = field(default_factory=time.monotonic)


def targets_from_state(st: PoolState, default: int) -> dict[str, int]:
    extra = st.targets_json or {}
    out = {k: int(extra.get(k, default)) for k in ADAPTER_KINDS}
    out["browser"], out["kimi_code"] = st.target_active_n, st.target_active_code_n
    return out


def set_target_on_state(st: PoolState, kind: str, n: int) -> None:
    if kind == "browser":
        st.target_active_n = n
    elif kind == "kimi_code":
        st.target_active_code_n = n
    else:
        st.targets_json = {**(st.targets_json or {}), kind: n}


def handle_from_row(a: Account) -> AccountHandle:
    return AccountHandle(
        id=a.id,
        label=a.label,
        email=a.email,
        adapter=a.adapter,
        session_path=a.session_path,
        session_blob=a.session_blob,
        device_id=a.device_id,
    )


def view_from_row(a: Account, leased_by: str | None, default_inflight: int) -> AccountView:
    return AccountView(
        id=a.id,
        label=a.label,
        adapter=a.adapter,
        status=a.status,
        is_live=a.is_live,
        cooldown_until=as_utc(a.cooldown_until),
        last_used_at=as_utc(a.last_used_at),
        max_inflight=a.max_inflight or default_inflight,
        remaining_ratio=a.remaining_ratio,
        consecutive_errors=a.consecutive_errors,
        msgs_today=a.msgs_today,
        leased_by=leased_by,
    )


class Pool:
    def __init__(self, settings: Settings, deps: AdapterDeps, notifier: Notifier | None = None):
        self.settings = settings
        self.deps = deps
        self.notifier = notifier or Notifier()
        self.live: dict[int, LiveAccount] = {}
        self.views: dict[int, AccountView] = {}
        self.targets: dict[str, int] = {k: settings.active_n for k in ADAPTER_KINDS}
        self._cond = asyncio.Condition()
        self._busy_ids: set[int] = set()  # waking / sleeping / health-checking
        self._killed = asyncio.Event()
        self.kill_reason = ""
        self._turn_tasks: set[asyncio.Task] = set()
        self._bg: list[asyncio.Task] = []
        self._kick = asyncio.Event()
        self._reconcile_lock = asyncio.Lock()
        self._lease_lock = asyncio.Lock()
        self._side_tasks: set[asyncio.Task] = set()

    # ================================================================ lifecycle

    async def start(self, background: bool = True) -> None:
        async with session_scope() as s:
            await s.execute(update(Account).values(is_live=False, current_task=""))
            await s.execute(
                update(Account).where(Account.status == AccountStatus.ACTIVE).values(status=AccountStatus.IDLE)
            )
            st = await s.get(PoolState, 1)
            if st is None:
                st = PoolState(id=1, target_active_n=self.settings.active_n, target_active_code_n=self.settings.active_n)
                s.add(st)
            if st.kill_switch:
                self._killed.set()
                self.kill_reason = st.kill_reason or "kill switch set in database"
        if self.deps.vault is not None:
            sealed = await self.deps.vault.seal_orphans(set())
            if sealed:
                log.info("sealed %d orphaned plaintext profiles: %s", len(sealed), ", ".join(sealed))
        await self.reconcile()
        if background:
            self._bg = [
                asyncio.create_task(self._reconcile_loop(), name="reconcile"),
                asyncio.create_task(self._health_loop(), name="health"),
            ]

    async def stop(self) -> None:
        for t in self._bg:
            t.cancel()
        for t in self._bg:
            with suppress(asyncio.CancelledError, Exception):
                await t
        self._bg = []
        await asyncio.gather(*(self._close_live(aid) for aid in list(self.live)), return_exceptions=True)

    def kick(self) -> None:
        self._kick.set()

    async def _reconcile_loop(self) -> None:
        while True:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._kick.wait(), timeout=self.settings.reconcile_interval_s)
            self._kick.clear()
            try:
                await self.reconcile()
            except Exception:
                log.exception("reconcile failed")

    # ================================================================ state sync

    async def refresh_views(self) -> None:
        lease_map = await lease_ops.active_lease_map()
        async with session_scope() as s:
            rows = (await s.execute(select(Account))).scalars().all()
        d = self.settings.max_inflight_per_account
        self.views = {a.id: view_from_row(a, lease_map.get(a.id), d) for a in rows}

    def _view(self, aid: int) -> AccountView | None:
        v = self.views.get(aid)
        la = self.live.get(aid)
        if v is None:
            return None
        if la is not None:
            return replace(v, is_live=True, inflight=la.inflight, draining=la.draining, max_inflight=la.max_inflight)
        return replace(v, is_live=False)

    async def _update(self, aid: int, **values: Any) -> None:
        async with session_scope() as s:
            await s.execute(update(Account).where(Account.id == aid).values(**values))
        v = self.views.get(aid)
        if v is not None:
            for k in ("status", "cooldown_until", "last_used_at", "remaining_ratio", "consecutive_errors", "msgs_today"):
                if k in values:
                    setattr(v, k, values[k])

    async def reconcile(self) -> None:
        async with self._reconcile_lock:
            now = utcnow()
            # --- kill switch (DB flag or KILL file) --------------------------------
            async with session_scope() as s:
                st = await s.get(PoolState, 1)
                db_kill = bool(st and st.kill_switch)
                if st:
                    self.targets = targets_from_state(st, self.settings.active_n)
            file_kill = self.settings.kill_file.exists()
            if (db_kill or file_kill) and not self._killed.is_set():
                await self.kill("KILL file present" if file_kill else ((st.kill_reason if st else "") or "kill flag in DB"), persist=False)
            elif not db_kill and not file_kill and self._killed.is_set():
                log.warning("kill switch cleared: resuming automation")
                self._killed.clear()
                self.kill_reason = ""

            # --- housekeeping --------------------------------------------------------
            await lease_ops.expire_leases(now)
            today, month = now.strftime("%Y-%m-%d"), now.strftime("%Y-%m")
            async with session_scope() as s:
                rows = (
                    await s.execute(
                        select(Account).where(Account.status == AccountStatus.COOLING_DOWN)
                    )
                ).scalars().all()
                for a in rows:
                    cu = as_utc(a.cooldown_until)
                    if cu is None or cu <= now:
                        a.status, a.cooldown_until, a.status_reason = AccountStatus.IDLE, None, ""
                await s.execute(update(Account).where(Account.usage_day != today).values(msgs_today=0, usage_day=today))
                await s.execute(
                    update(Account).where(Account.usage_month != month).values(msgs_month=0, usage_month=month)
                )
            await self.refresh_views()
            if self._killed.is_set():
                return

            # --- active set ----------------------------------------------------------
            wakes: list[int] = []
            for kind in ADAPTER_KINDS:
                vs = [self._view(aid) for aid, v in self.views.items() if v.adapter == kind and aid not in self._busy_ids]
                wake, sleep = plan_scale([v for v in vs if v], self.targets.get(kind, 0), now)
                wakes.extend(wake)
                for aid in sleep:
                    if aid in self.live:
                        self._spawn(self._sleep(aid, drain=True))
            # recycle long-lived idle browser contexts (Chromium memory creep); they are re-woken next pass
            if self.settings.recycle_after_s > 0:
                for aid, la in list(self.live.items()):
                    if (la.kind == "browser" and la.inflight == 0 and not la.draining
                            and time.monotonic() - la.since > self.settings.recycle_after_s):
                        log.info("recycling browser context for %s", la.label)
                        self._spawn(self._sleep(aid, drain=True))
            if wakes:
                sem = asyncio.Semaphore(4)

                async def _w(aid: int) -> None:
                    async with sem:
                        await self._wake(aid)

                await asyncio.gather(*(_w(a) for a in wakes), return_exceptions=True)
            await self._capacity_alerts(now)

    def _spawn(self, coro: Any) -> None:
        t = asyncio.create_task(coro)
        self._side_tasks.add(t)
        t.add_done_callback(self._side_tasks.discard)

    # ================================================================ wake / sleep

    async def _wake(self, aid: int) -> None:
        if aid in self.live or aid in self._busy_ids or self._killed.is_set():
            return
        self._busy_ids.add(aid)
        try:
            async with session_scope() as s:
                row = await s.get(Account, aid)
                if row is None or row.status not in (AccountStatus.IDLE, AccountStatus.ACTIVE):
                    return
                handle = handle_from_row(row)
                max_inflight = row.max_inflight or self.settings.max_inflight_per_account
            adapter = build_adapter(handle, self.deps)
            try:
                await asyncio.wait_for(adapter.start(), timeout=180)
            except BaseException as exc:
                with suppress(Exception):
                    await adapter.close()
                if isinstance(exc, asyncio.CancelledError):
                    raise
                await self.record_failure(aid, exc, during="wake")
                return
            self.live[aid] = LiveAccount(aid, handle.label, handle.adapter, adapter, max_inflight)
            await self._update(aid, is_live=True, status=AccountStatus.ACTIVE)
            log.info("account %s is live (%s)", handle.label, handle.adapter)
        finally:
            self._busy_ids.discard(aid)
        async with self._cond:
            self._cond.notify_all()

    async def _sleep(self, aid: int, drain: bool = True) -> None:
        la = self.live.get(aid)
        if la is None:
            return
        la.draining = True
        if drain:
            async with self._cond:
                await self._cond.wait_for(lambda: la.inflight == 0)
        await self._close_live(aid)

    async def _close_live(self, aid: int) -> None:
        la = self.live.pop(aid, None)
        if la is None:
            return
        self._busy_ids.add(aid)
        try:
            with suppress(Exception):
                await asyncio.wait_for(la.adapter.close(), timeout=60)
            async with session_scope() as s:
                row = await s.get(Account, aid)
                if row is not None:
                    row.is_live, row.current_task = False, ""
                    if row.status == AccountStatus.ACTIVE:
                        row.status = AccountStatus.IDLE
                    status = row.status
            if aid in self.views:
                self.views[aid].is_live, self.views[aid].status = False, status
            log.info("account %s closed (dormant)", la.label)
        finally:
            self._busy_ids.discard(aid)
        async with self._cond:
            self._cond.notify_all()

    # ================================================================ routing

    def candidates(
        self, kind: str, lease_id: str | None, now: datetime, only_id: int | None = None
    ) -> list[AccountView]:
        out = []
        for aid, la in self.live.items():
            if la.kind != kind or (only_id is not None and aid != only_id):
                continue
            v = self._view(aid)
            if v is not None and routable(v, now, lease_id):
                out.append(v)
        return out

    def _any_usable(self, kind: str, lease_id: str | None) -> bool:
        """Could a request for this adapter type ever be served without human action?"""
        now = utcnow()
        for aid, v in self.views.items():
            if v.adapter != kind:
                continue
            vv = self._view(aid) or v
            if routable(vv, now, lease_id) or aid in self._busy_ids:
                return True
        return False

    def check_killed(self) -> None:
        if self._killed.is_set():
            raise KilledError(self.kill_reason or "kill switch engaged")

    @property
    def killed(self) -> bool:
        return self._killed.is_set()

    @asynccontextmanager
    async def acquire(
        self,
        *,
        kind: str,
        strategy: str,
        sticky_id: int | None = None,
        exclude: set[int] | frozenset[int] = frozenset(),
        lease_id: str | None = None,
        timeout: float | None = None,
        task_label: str = "",
        only_id: int | None = None,
    ) -> AsyncIterator[LiveAccount]:
        timeout = self.settings.acquire_timeout_s if timeout is None else timeout
        deadline = time.monotonic() + timeout
        async with self._cond:
            while True:
                self.check_killed()
                cands = self.candidates(kind, lease_id, utcnow(), only_id)
                pick = choose(cands, strategy, sticky_id=sticky_id, exclude=exclude)
                if pick is not None:
                    la = self.live[pick.id]
                    la.inflight += 1
                    break
                if not self._any_usable(kind, lease_id):
                    raise NoCapacity(
                        f"no usable {kind} accounts (none added, or all need login / disabled / cooling down)"
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise NoCapacity(f"no {kind} account free within {timeout:.0f}s")
                try:
                    await asyncio.wait_for(self._cond.wait(), timeout=min(remaining, 1.0))
                except TimeoutError:
                    pass
        la.current_task = task_label
        await self._update(la.id, current_task=task_label[:255])
        try:
            yield la
        finally:
            async with self._cond:
                la.inflight -= 1
                if la.inflight == 0:
                    la.current_task = ""
                self._cond.notify_all()
            if la.inflight == 0:
                with suppress(Exception):
                    await self._update(la.id, current_task="")

    def track(self, task: asyncio.Task) -> None:
        """Register an in-flight turn so the kill switch can cancel it."""
        self._turn_tasks.add(task)
        task.add_done_callback(self._turn_tasks.discard)

    # ================================================================ outcomes

    async def record_success(self, aid: int) -> None:
        now = utcnow()
        async with session_scope() as s:
            row = await s.get(Account, aid)
            if row is None:
                return
            today, month = now.strftime("%Y-%m-%d"), now.strftime("%Y-%m")
            row.msgs_today = (row.msgs_today if row.usage_day == today else 0) + 1
            row.msgs_month = (row.msgs_month if row.usage_month == month else 0) + 1
            row.usage_day, row.usage_month = today, month
            row.last_used_at, row.consecutive_errors, row.cooldown_strikes = now, 0, 0
            msgs = row.msgs_today
        v = self.views.get(aid)
        if v:
            v.last_used_at, v.consecutive_errors, v.msgs_today = now, 0, msgs

    async def record_failure(self, aid: int, exc: BaseException, during: str = "turn") -> None:
        """Apply the status machine for an adapter failure."""
        now = utcnow()
        msg = f"{type(exc).__name__}: {str(exc)[:300]}"
        async with session_scope() as s:
            row = await s.get(Account, aid)
            if row is None:
                return
            label = row.label
            row.last_error, row.last_error_at = msg, now
            row.error_count += 1
            close = False
            if isinstance(exc, NeedsLogin):
                row.status, row.status_reason, row.last_needs_login_at = AccountStatus.NEEDS_LOGIN, str(exc)[:255], now
                close = True
                alert = ("needs_login", f"{label} needs a manual login: {exc}")
            elif isinstance(exc, UsageLimited):
                until = exc.reset_at or backoff_until(
                    row.cooldown_strikes, self.settings.cooldown_base_s, self.settings.cooldown_max_s, now
                )
                row.status, row.cooldown_until = AccountStatus.COOLING_DOWN, until
                row.status_reason = "usage limit" + ("" if exc.reset_at else " (no reset time shown; backoff)")
                row.cooldown_strikes += 1
                close = True
                alert = None
            elif isinstance(exc, PlanInactive):
                row.status, row.status_reason = AccountStatus.DISABLED, str(exc)[:255]
                close = True
                alert = ("plan_inactive", f"{label} disabled: {exc}")
            else:
                row.consecutive_errors += 1
                alert = None
                if row.consecutive_errors >= CIRCUIT_BREAKER_ERRORS:
                    row.status = AccountStatus.COOLING_DOWN
                    row.cooldown_until = backoff_until(row.cooldown_strikes, 300, self.settings.cooldown_max_s, now)
                    row.status_reason = f"{row.consecutive_errors} consecutive errors (circuit breaker)"
                    row.cooldown_strikes += 1
                    close = True
            status, cooldown, cons = row.status, row.cooldown_until, row.consecutive_errors
        v = self.views.get(aid)
        if v:
            v.status, v.cooldown_until, v.consecutive_errors = status, as_utc(cooldown), cons
        log.warning("account %s failed during %s: %s -> %s", label, during, type(exc).__name__, status)
        if alert:
            await self.notifier.notify(alert[0], alert[1], account_id=aid)
        else:
            await self.notifier.record(f"fail:{type(exc).__name__}", f"{label}: {msg}", aid)
        if close and aid in self.live:
            self._spawn(self._sleep(aid, drain=True))
        self.kick()

    async def _capacity_alerts(self, now: datetime) -> None:
        total = len(self.views)
        if total == 0:
            return
        avail = sum(1 for v in self.views.values() if routable(v, now))
        cooling = sum(1 for v in self.views.values() if v.status == AccountStatus.COOLING_DOWN)
        if avail < self.settings.low_capacity_threshold:
            await self.notifier.notify(
                "low_capacity", f"only {avail}/{total} accounts routable", key="low_capacity"
            )
        if cooling / total >= self.settings.mass_cooldown_fraction:
            await self.notifier.notify(
                "mass_cooldown", f"{cooling}/{total} accounts are cooling down", key="mass_cooldown"
            )

    # ================================================================ kill switch

    async def kill(self, reason: str = "manual", persist: bool = True) -> None:
        self._killed.set()
        self.kill_reason = reason
        if persist:
            async with session_scope() as s:
                st = await s.get(PoolState, 1)
                if st:
                    st.kill_switch, st.kill_reason = True, reason[:255]
        for t in list(self._turn_tasks):
            t.cancel()
        async with self._cond:
            self._cond.notify_all()
        await asyncio.gather(*(self._close_live(aid) for aid in list(self.live)), return_exceptions=True)
        await self.notifier.notify("kill_switch", f"kill switch engaged: {reason}", key="kill")

    async def resume(self) -> None:
        async with session_scope() as s:
            st = await s.get(PoolState, 1)
            if st:
                st.kill_switch, st.kill_reason = False, ""
        self.settings.kill_file.unlink(missing_ok=True)
        self._killed.clear()
        self.kill_reason = ""
        await self.notifier.record("resume", "automation resumed")
        self.kick()

    # ================================================================ admin ops

    async def set_target(self, n: int, kind: str = "browser") -> None:
        async with session_scope() as s:
            st = await s.get(PoolState, 1)
            set_target_on_state(st, kind, n)
        self.targets[kind] = n
        await self.notifier.record("scale", f"{kind} active set -> {n}")
        self.kick()

    async def lease(self, k: int, ttl_s: int, holder: str = "", note: str = "") -> dict:
        async with self._lease_lock:
            await self.refresh_views()
            views = [v for v in (self._view(a) for a in self.views) if v]
            lid, ids, exp = await lease_ops.create_lease(views, k, ttl_s, holder, note)
        await self.refresh_views()
        self.kick()
        return {"id": lid, "account_ids": ids, "expires_at": exp.isoformat()}

    async def check_account(self, aid: int) -> HealthResult:
        """Health-check one account now (live or dormant) and apply the result."""
        la = self.live.get(aid)
        if la is not None:
            res = await la.adapter.check_health()
        else:
            if aid in self._busy_ids:
                return HealthResult(True, "ok", "busy")
            self._busy_ids.add(aid)
            try:
                async with session_scope() as s:
                    row = await s.get(Account, aid)
                    if row is None:
                        raise KeyError(aid)
                    handle = handle_from_row(row)
                adapter = build_adapter(handle, self.deps)
                try:
                    res = await asyncio.wait_for(adapter.check_health(), timeout=180)
                except TimeoutError:
                    res = HealthResult(False, "error", "health check timed out")
                finally:
                    with suppress(Exception):
                        await adapter.close()
            finally:
                self._busy_ids.discard(aid)
        await self._apply_health(aid, res)
        return res

    async def _apply_health(self, aid: int, res: HealthResult) -> None:
        now = utcnow()
        await self._update(aid, last_health_check=now, last_health_ok=res.ok)
        if res.status == "needs_login":
            await self.record_failure(aid, NeedsLogin(res.detail or "health check: logged out"), during="health")
        elif res.status == "usage_limited":
            await self.record_failure(aid, UsageLimited(res.detail, res.reset_at), during="health")
        elif res.status == "error":
            await self._update(aid, last_error=f"health: {res.detail}"[:2000], last_error_at=now)

    async def _health_loop(self) -> None:
        sem = asyncio.Semaphore(max(1, self.settings.health_concurrency))
        while True:
            await asyncio.sleep(60)
            if self._killed.is_set():
                continue
            try:
                cutoff = utcnow() - timedelta(seconds=self.settings.health_interval_s)
                async with session_scope() as s:
                    rows = (
                        await s.execute(
                            select(Account.id, Account.last_health_check).where(
                                Account.status == AccountStatus.IDLE, Account.is_live.is_(False)
                            )
                        )
                    ).all()
                due = [
                    aid
                    for aid, lhc in sorted(rows, key=lambda r: as_utc(r[1]) or datetime.min.replace(tzinfo=cutoff.tzinfo))
                    if (as_utc(lhc) is None or as_utc(lhc) < cutoff) and aid not in self.live and aid not in self._busy_ids
                ][: self.settings.health_concurrency * 2]

                async def _one(aid: int) -> None:
                    async with sem:
                        if not self._killed.is_set():
                            await self.check_account(aid)

                await asyncio.gather(*(_one(a) for a in due), return_exceptions=True)
            except Exception:
                log.exception("health loop iteration failed")

    # ================================================================ dashboard

    async def snapshot(self) -> dict:
        now = utcnow()
        lease_map = await lease_ops.active_lease_map(now)
        async with session_scope() as s:
            rows = (await s.execute(select(Account).order_by(Account.label))).scalars().all()
        accounts = []
        for a in rows:
            la = self.live.get(a.id)
            cu = as_utc(a.cooldown_until)
            accounts.append(
                {
                    "id": a.id,
                    "label": a.label,
                    "email": a.email,
                    "adapter": a.adapter,
                    "plan_tier": a.plan_tier,
                    "status": a.status,
                    "status_reason": a.status_reason,
                    "live": la is not None,
                    "draining": bool(la and la.draining),
                    "inflight": la.inflight if la else 0,
                    "current_task": (la.current_task if la else "") or "",
                    "msgs_today": a.msgs_today,
                    "msgs_month": a.msgs_month,
                    "remaining_ratio": a.remaining_ratio,
                    "cooldown_until": cu.isoformat() if cu else None,
                    "cooldown_remaining_s": max(0, int((cu - now).total_seconds())) if cu else 0,
                    "last_used_at": _iso(a.last_used_at),
                    "last_health_check": _iso(a.last_health_check),
                    "last_health_ok": a.last_health_ok,
                    "last_needs_login_at": _iso(a.last_needs_login_at),
                    "last_login_at": _iso(a.last_login_at),
                    "last_error": a.last_error,
                    "last_error_at": _iso(a.last_error_at),
                    "error_count": a.error_count,
                    "lease_id": lease_map.get(a.id),
                    "tags": a.tags or [],
                    "notes": a.notes,
                }
            )
        by_status: dict[str, int] = {}
        for x in accounts:
            by_status[x["status"]] = by_status.get(x["status"], 0) + 1
        return {
            "now": now.isoformat(),
            "killed": self.killed,
            "kill_reason": self.kill_reason,
            "targets": self.targets,
            "live": len(self.live),
            "live_by_kind": {k: sum(1 for la in self.live.values() if la.kind == k) for k in ADAPTER_KINDS},
            "total": len(accounts),
            "by_status": by_status,
            "inflight": sum(la.inflight for la in self.live.values()),
            "routable": sum(1 for v in self.views.values() if routable(v, now)),
            "accounts": accounts,
        }


def _iso(dt: datetime | None) -> str | None:
    dt = as_utc(dt)
    return dt.isoformat() if dt else None
