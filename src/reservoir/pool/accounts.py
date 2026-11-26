"""Account onboarding and admin operations (used by the CLI; no server restart needed)."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy import delete, select

from ..adapters import build_adapter
from ..adapters.base import HealthResult, NeedsLogin
from ..db import Account, AccountStatus, AdapterKind, session_scope
from ..db.models import utcnow
from ..runtime import Runtime
from .manager import handle_from_row

log = logging.getLogger(__name__)

StatusFn = Callable[[str], None]


class AccountExists(Exception):
    pass


async def get_account(label: str) -> Account | None:
    async with session_scope() as s:
        return (await s.execute(select(Account).where(Account.label == label))).scalar_one_or_none()


async def list_accounts() -> list[Account]:
    async with session_scope() as s:
        return list((await s.execute(select(Account).order_by(Account.label))).scalars().all())


async def _run_login(rt: Runtime, row: Account, on_status: StatusFn, done_signal: Callable[[], Awaitable[bool]] | None,
                     on_device_prompt: Callable[[str, str | None, int | None], Any] | None,
                     login_method: str = "device") -> None:
    adapter = build_adapter(handle_from_row(row), rt.deps)
    try:
        if row.adapter == AdapterKind.BROWSER:
            await adapter.login_interactive(done_signal=done_signal, on_status=on_status)  # type: ignore[call-arg]
        elif row.adapter == "codex":
            await adapter.login_interactive(on_prompt=on_device_prompt, method=login_method)  # type: ignore[call-arg]
            tok = getattr(adapter, "_tokens", None)
            if tok is not None:  # fill in what ChatGPT told us about the account
                async with session_scope() as s:
                    r = await s.get(Account, row.id)
                    if r is not None:
                        r.email = r.email or tok.email
                        r.plan_tier = r.plan_tier or tok.plan
        else:
            await adapter.login_interactive(on_prompt=on_device_prompt)  # type: ignore[call-arg]
    finally:
        await adapter.close()


async def _health(rt: Runtime, label: str) -> HealthResult:
    row = await get_account(label)
    assert row is not None
    adapter = build_adapter(handle_from_row(row), rt.deps)
    try:
        return await adapter.check_health()
    finally:
        await adapter.close()


async def _finish(label: str, res: HealthResult) -> None:
    now = utcnow()
    async with session_scope() as s:
        row = (await s.execute(select(Account).where(Account.label == label))).scalar_one()
        row.last_login_at, row.last_health_check, row.last_health_ok = now, now, res.ok
        if res.ok:
            row.status, row.status_reason = AccountStatus.IDLE, ""
            if res.status == "usage_limited":
                row.status, row.cooldown_until, row.status_reason = AccountStatus.COOLING_DOWN, res.reset_at, "usage limit"
        else:
            row.status, row.status_reason = AccountStatus.NEEDS_LOGIN, f"post-login health: {res.detail}"[:255]
            row.last_needs_login_at = now


async def add_account(
    rt: Runtime,
    *,
    label: str,
    email: str,
    adapter: str,
    plan_tier: str = "",
    tags: list[str] | None = None,
    notes: str = "",
    on_status: StatusFn = print,
    done_signal: Callable[[], Awaitable[bool]] | None = None,
    on_device_prompt: Callable[[str, str | None, int | None], Any] | None = None,
    login_method: str = "device",
) -> HealthResult:
    from ..adapters import ADAPTER_KINDS

    if adapter not in ADAPTER_KINDS:
        raise ValueError(f"adapter must be one of {', '.join(ADAPTER_KINDS)}")
    if await get_account(label) is not None:
        raise AccountExists(label)
    async with session_scope() as s:
        row = Account(
            label=label,
            email=email,
            adapter=adapter,
            plan_tier=plan_tier,
            tags=tags or [],
            notes=notes,
            status=AccountStatus.NEEDS_LOGIN,
            status_reason="onboarding",
            device_id=str(uuid.uuid4()) if adapter in (AdapterKind.KIMI_CODE, "codex") else None,
            session_path=str(rt.vault.archive_path(label)) if adapter == AdapterKind.BROWSER else None,
        )
        s.add(row)
        await s.flush()
        await s.refresh(row)
    try:
        await _run_login(rt, row, on_status, done_signal, on_device_prompt, login_method)
    except NeedsLogin as exc:
        # The human didn't finish (code expired, window closed, denied): keep the account so
        # "Sign in" can be retried later instead of re-entering it.
        async with session_scope() as s:
            r = await s.get(Account, row.id)
            if r is not None:
                r.status_reason = f"sign-in not completed: {exc}"[:255]
                r.last_needs_login_at = utcnow()
        raise
    except BaseException:
        async with session_scope() as s:
            await s.execute(delete(Account).where(Account.label == label))
        rt.vault.delete(label)
        raise
    on_status("Login captured. Running health check...")
    res = await _health(rt, label)
    await _finish(label, res)
    return res


async def relogin(
    rt: Runtime,
    label: str,
    *,
    on_status: StatusFn = print,
    done_signal: Callable[[], Awaitable[bool]] | None = None,
    on_device_prompt: Callable[[str, str | None, int | None], Any] | None = None,
    wait_release_s: float = 30,
    login_method: str = "device",
    on_wait: Callable[[], Any] | None = None,
) -> HealthResult:
    row = await get_account(label)
    if row is None:
        raise KeyError(label)
    async with session_scope() as s:
        r = await s.get(Account, row.id)
        r.status, r.status_reason = AccountStatus.NEEDS_LOGIN, "re-login in progress"
    # If the server has it live, its reconcile loop will close it within a few seconds.
    deadline = time.monotonic() + wait_release_s
    if on_wait is not None:
        on_wait()  # e.g. kick the running pool so it closes the account now
    while (await get_account(label)).is_live:  # type: ignore[union-attr]
        if time.monotonic() > deadline:
            raise RuntimeError(f"{label} is still live in the running server; try again in a moment")
        await asyncio.sleep(1)
    row = await get_account(label)
    try:
        await _run_login(rt, row, on_status, done_signal, on_device_prompt, login_method)  # type: ignore[arg-type]
    except BaseException as exc:
        async with session_scope() as s:
            r = await s.get(Account, row.id)  # type: ignore[union-attr]
            if r is not None:
                r.status_reason = f"sign-in not completed: {type(exc).__name__}: {exc}"[:255]
                r.last_needs_login_at = utcnow()
        raise
    on_status("Login captured. Running health check...")
    res = await _health(rt, label)
    await _finish(label, res)
    return res


async def set_status(label: str, status: str, reason: str = "") -> None:
    async with session_scope() as s:
        row = (await s.execute(select(Account).where(Account.label == label))).scalar_one_or_none()
        if row is None:
            raise KeyError(label)
        row.status, row.status_reason = status, reason
        if status == AccountStatus.IDLE:
            row.cooldown_until, row.consecutive_errors = None, 0


async def remove_account(rt: Runtime, label: str) -> None:
    async with session_scope() as s:
        await s.execute(delete(Account).where(Account.label == label))
    rt.vault.delete(label)


async def update_meta(label: str, **fields: Any) -> None:
    async with session_scope() as s:
        row = (await s.execute(select(Account).where(Account.label == label))).scalar_one_or_none()
        if row is None:
            raise KeyError(label)
        for k, v in fields.items():
            if v is not None:
                setattr(row, k, v)
