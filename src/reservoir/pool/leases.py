"""Exclusive leases: a job reserves K accounts; leases expire on their own if the job dies."""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import select, update

from ..db import Lease, LeaseAccount, as_utc, session_scope
from ..db.models import utcnow
from .scheduling import AccountView, allocate_lease


async def active_lease_map(now: datetime | None = None) -> dict[int, str]:
    """account_id -> lease_id for every unexpired, unreleased lease."""
    now = now or utcnow()
    async with session_scope() as s:
        rows = (
            await s.execute(
                select(LeaseAccount.account_id, Lease.id, Lease.expires_at)
                .join(Lease, Lease.id == LeaseAccount.lease_id)
                .where(Lease.released_at.is_(None))
            )
        ).all()
    return {aid: lid for aid, lid, exp in rows if as_utc(exp) > now}


async def expire_leases(now: datetime | None = None) -> list[str]:
    now = now or utcnow()
    async with session_scope() as s:
        leases = (await s.execute(select(Lease).where(Lease.released_at.is_(None)))).scalars().all()
        expired = [lz for lz in leases if as_utc(lz.expires_at) <= now]
        for lz in expired:
            lz.released_at = now
        return [lz.id for lz in expired]


async def create_lease(
    views: list[AccountView], k: int, ttl_s: int, holder: str = "", note: str = "", now: datetime | None = None
) -> tuple[str, list[int], datetime]:
    now = now or utcnow()
    ids = allocate_lease(views, k, now)
    expires = now + timedelta(seconds=ttl_s)
    async with session_scope() as s:
        lease = Lease(holder=holder, note=note, created_at=now, expires_at=expires)
        lease.accounts = [LeaseAccount(account_id=i) for i in ids]
        s.add(lease)
        await s.flush()
        lid = lease.id
    return lid, ids, expires


async def renew_lease(lease_id: str, ttl_s: int, now: datetime | None = None) -> datetime:
    now = now or utcnow()
    expires = now + timedelta(seconds=ttl_s)
    async with session_scope() as s:
        res = await s.execute(
            update(Lease).where(Lease.id == lease_id, Lease.released_at.is_(None)).values(expires_at=expires)
        )
        if res.rowcount == 0:
            raise KeyError(f"lease {lease_id} not found or already released")
    return expires


async def release_lease(lease_id: str, now: datetime | None = None) -> bool:
    now = now or utcnow()
    async with session_scope() as s:
        res = await s.execute(
            update(Lease).where(Lease.id == lease_id, Lease.released_at.is_(None)).values(released_at=now)
        )
        return res.rowcount > 0


async def list_leases(include_released: bool = False) -> list[dict]:
    now = utcnow()
    async with session_scope() as s:
        q = select(Lease).order_by(Lease.created_at.desc())
        if not include_released:
            q = q.where(Lease.released_at.is_(None))
        leases = (await s.execute(q)).scalars().all()
        out = []
        for lz in leases:
            exp = as_utc(lz.expires_at)
            if not include_released and exp <= now:
                continue
            out.append(
                {
                    "id": lz.id,
                    "holder": lz.holder,
                    "note": lz.note,
                    "created_at": as_utc(lz.created_at).isoformat(),
                    "expires_at": exp.isoformat(),
                    "released_at": as_utc(lz.released_at).isoformat() if lz.released_at else None,
                    "account_ids": [la.account_id for la in lz.accounts],
                }
            )
        return out
