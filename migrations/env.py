"""Alembic env (async). Works with sqlite+aiosqlite and postgresql+asyncpg."""

from __future__ import annotations

import asyncio

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from reservoir.db.models import Base
from reservoir.settings import get_settings

config = context.config
target_metadata = Base.metadata


def _url() -> str:
    return config.attributes.get("url") or get_settings().db_url


def run_migrations_offline() -> None:
    context.configure(url=_url(), target_metadata=target_metadata, literal_binds=True, render_as_batch=True)
    with context.begin_transaction():
        context.run_migrations()


def _do_run(connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        render_as_batch=connection.dialect.name == "sqlite",
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    engine = create_async_engine(_url())
    async with engine.connect() as conn:
        await conn.run_sync(_do_run)
    await engine.dispose()


def _run_async(coro) -> None:
    """Run even when called from inside a running event loop (server startup)."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(coro)
        return
    import threading

    err: list[BaseException] = []

    def _t() -> None:
        try:
            asyncio.run(coro)
        except BaseException as exc:  # pragma: no cover
            err.append(exc)

    th = threading.Thread(target=_t)
    th.start()
    th.join()
    if err:
        raise err[0]


if context.is_offline_mode():
    run_migrations_offline()
else:
    _run_async(run_migrations_online())
