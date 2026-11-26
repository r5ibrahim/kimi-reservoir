"""Pure scheduling decisions (no I/O): routing choice, active-set planning, lease allocation.

Kept side-effect free so they are trivially unit-testable.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ROUTABLE_STATUSES = {"active", "idle"}
LIVE_ELIGIBLE_STATUSES = {"active", "idle"}


class NoCapacity(Exception):
    pass


class Strategy:
    STICKY = "sticky"
    LRU = "lru"
    LEAST_LOADED = "least_loaded"
    MOST_REMAINING = "most_remaining"
    ALL = ("sticky", "lru", "least_loaded", "most_remaining")


@dataclass
class AccountView:
    id: int
    label: str = ""
    adapter: str = "browser"
    status: str = "idle"
    is_live: bool = False
    draining: bool = False
    cooldown_until: datetime | None = None
    last_used_at: datetime | None = None
    inflight: int = 0
    max_inflight: int = 1
    remaining_ratio: float | None = None
    consecutive_errors: int = 0
    msgs_today: int = 0
    leased_by: str | None = None

    @property
    def free(self) -> bool:
        return self.inflight < self.max_inflight


def is_cooling(a: AccountView, now: datetime) -> bool:
    return a.status == "cooling_down" and (a.cooldown_until is None or a.cooldown_until > now)


def routable(a: AccountView, now: datetime, lease_id: str | None = None) -> bool:
    """May this account serve a request (ignoring whether a slot is free right now)?"""
    if a.status not in ROUTABLE_STATUSES or a.draining:
        return False
    if a.cooldown_until is not None and a.cooldown_until > now:
        return False
    if lease_id is None:
        return a.leased_by is None
    return a.leased_by == lease_id


def _lru_key(a: AccountView) -> tuple:
    return (a.last_used_at or EPOCH, a.id)


def choose(
    candidates: Sequence[AccountView],
    strategy: str,
    *,
    sticky_id: int | None = None,
    exclude: Iterable[int] = (),
) -> AccountView | None:
    """Pick one account with a free slot, or None."""
    excl = set(exclude)
    free = [a for a in candidates if a.free and a.id not in excl]
    if not free:
        return None
    if strategy == Strategy.STICKY:
        for a in free:
            if a.id == sticky_id:
                return a
        strategy = Strategy.LRU
    if strategy == Strategy.LRU:
        return min(free, key=_lru_key)
    if strategy == Strategy.LEAST_LOADED:
        return min(free, key=lambda a: (a.inflight / max(a.max_inflight, 1), a.msgs_today, *_lru_key(a)))
    if strategy == Strategy.MOST_REMAINING:
        return max(
            free,
            key=lambda a: (
                a.remaining_ratio if a.remaining_ratio is not None else 0.5,
                -(a.last_used_at or EPOCH).timestamp(),
            ),
        )
    raise ValueError(f"unknown strategy {strategy!r}")


def health_rank(a: AccountView) -> tuple:
    """Lower is healthier: fewer recent errors, more remaining usage, least recently used."""
    rem = a.remaining_ratio if a.remaining_ratio is not None else 0.5
    return (a.consecutive_errors, -rem, *_lru_key(a))


def plan_scale(
    accounts: Sequence[AccountView], target_n: int, now: datetime
) -> tuple[list[int], list[int]]:
    """Return (wake_ids, sleep_ids) to move the live set toward target_n.

    * Live accounts that are no longer eligible (needs_login / disabled / cooling) always sleep.
    * Leased accounts get priority to be live.
    * Scale-down prefers idle (no in-flight) unleased accounts, then the least healthy.
    """
    target_n = max(0, target_n)
    sleep: list[int] = []
    live_ok: list[AccountView] = []
    for a in accounts:
        if not a.is_live or a.draining:
            continue
        if a.status in LIVE_ELIGIBLE_STATUSES and not is_cooling(a, now):
            live_ok.append(a)
        else:
            sleep.append(a.id)

    wake: list[int] = []
    if len(live_ok) < target_n:
        pool = [
            a
            for a in accounts
            if not a.is_live and a.status in LIVE_ELIGIBLE_STATUSES and not is_cooling(a, now)
        ]
        pool.sort(key=lambda a: (a.leased_by is None, *health_rank(a)))
        wake = [a.id for a in pool[: target_n - len(live_ok)]]
    elif len(live_ok) > target_n:
        surplus = len(live_ok) - target_n
        ordered = sorted(live_ok, key=health_rank, reverse=True)  # least healthy first
        ordered.sort(key=lambda a: (a.leased_by is not None, a.inflight > 0))  # stable: unleased, idle first
        sleep.extend(a.id for a in ordered[:surplus])
    return wake, sleep


def allocate_lease(accounts: Sequence[AccountView], k: int, now: datetime) -> list[int]:
    """Pick k routable, unleased accounts for an exclusive lease (live ones first)."""
    if k <= 0:
        raise ValueError("lease size must be positive")
    pool = [a for a in accounts if routable(a, now)]
    pool.sort(key=lambda a: (not a.is_live, *health_rank(a)))
    if len(pool) < k:
        raise NoCapacity(f"only {len(pool)} accounts available for lease, {k} requested")
    return [a.id for a in pool[:k]]


def backoff_until(strikes: int, base_s: int, max_s: int, now: datetime) -> datetime:
    """Exponential cooldown when the site gave no reset time."""
    secs = min(max_s, base_s * (2 ** max(0, strikes)))
    return now + timedelta(seconds=secs)
