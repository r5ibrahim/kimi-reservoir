"""Async engine / session factory. SQLite (WAL) by default, Postgres via asyncpg."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from .models import Base, PoolState

_engine: AsyncEngine | None = None
_factory: async_sessionmaker[AsyncSession] | None = None


def _sqlite_pragmas(dbapi_conn, _record) -> None:
    cur = dbapi_conn.cursor()
    cur.execute("PRAGMA journal_mode=WAL")
    cur.execute("PRAGMA busy_timeout=10000")
    cur.execute("PRAGMA foreign_keys=ON")
    cur.close()


def init_engine(url: str) -> AsyncEngine:
    global _engine, _factory
    if _engine is not None:
        return _engine
    _engine = create_async_engine(url, future=True, pool_pre_ping=True)
    if url.startswith("sqlite"):
        event.listen(_engine.sync_engine, "connect", _sqlite_pragmas)
    _factory = async_sessionmaker(_engine, expire_on_commit=False)
    return _engine


async def dispose_engine() -> None:
    global _engine, _factory
    if _engine is not None:
        await _engine.dispose()
    _engine, _factory = None, None


def get_engine() -> AsyncEngine:
    if _engine is None:
        from ..settings import get_settings

        init_engine(get_settings().db_url)
    assert _engine is not None
    return _engine


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    get_engine()
    assert _factory is not None
    async with _factory() as s:
        try:
            yield s
            await s.commit()
        except BaseException:
            await s.rollback()
            raise


async def create_all(default_active_n: int = 20) -> None:
    """Create tables directly (tests / first run). Production: `pool db upgrade` (Alembic)."""
    eng = get_engine()
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await ensure_pool_state(default_active_n)


async def ensure_pool_state(default_active_n: int = 20) -> PoolState:
    async with session_scope() as s:
        st = (await s.execute(select(PoolState).where(PoolState.id == 1))).scalar_one_or_none()
        if st is None:
            st = PoolState(id=1, target_active_n=default_active_n, updated_at=datetime.now(UTC))
            s.add(st)
        return st


def as_utc(dt: datetime | None) -> datetime | None:
    """SQLite drops tzinfo; normalise everything read back to aware UTC."""
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
