from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from reservoir.adapters import AdapterDeps
from reservoir.adapters.base import (
    AccountHandle,
    AdapterError,
    ConversationRef,
    Done,
    HealthResult,
    LimitsStatus,
    OutgoingMessage,
    RemoteRef,
    SessionAdapter,
    SessionStore,
    StreamEvent,
    TextDelta,
)
from reservoir.crypto import Cipher, generate_key, set_cipher
from reservoir.crypto import _decode_key as decode_key
from reservoir.db import Account, AccountStatus, create_all, dispose_engine, init_engine, session_scope
from reservoir.notify import Notifier
from reservoir.settings import Settings


class MemoryStore(SessionStore):
    def __init__(self) -> None:
        self.blobs: dict[int, bytes] = {}

    async def save_blob(self, account_id: int, blob: bytes) -> None:
        self.blobs[account_id] = blob

    async def load_blob(self, account_id: int) -> bytes | None:
        return self.blobs.get(account_id)


class Script:
    """Per-label scripted behaviours for FakeAdapter.

    Behaviours (consumed in order; the last one repeats):
      ("ok", "text")                     stream the text word by word
      ("fail_before", ExcInstance)       raise before any text
      ("fail_mid", "partial", ExcInst)   stream "partial" then raise
      ("hang",)                          block until cancelled
      ("gate", asyncio.Event, "text")    wait for the event, then stream text
    """

    def __init__(self) -> None:
        self.plans: dict[str, deque] = defaultdict(lambda: deque([("ok", "hello from {label}")]))
        self.calls: list[tuple[str, ConversationRef, OutgoingMessage]] = []
        self.started: list[str] = []
        self.closed: list[str] = []
        self.start_errors: dict[str, BaseException] = {}
        self.health: dict[str, HealthResult] = {}

    def set(self, label: str, *behaviours: tuple) -> None:
        self.plans[label] = deque(behaviours)

    def next(self, label: str) -> tuple:
        q = self.plans[label]
        return q.popleft() if len(q) > 1 else q[0]


class FakeAdapter(SessionAdapter):
    kind = "fake"

    def __init__(self, account: AccountHandle, script: Script):
        super().__init__(account)
        self.script = script

    async def login_interactive(self, **_kw) -> None:
        return None

    async def start(self) -> None:
        err = self.script.start_errors.get(self.account.label)
        if err:
            raise err
        self.script.started.append(self.account.label)

    async def check_health(self) -> HealthResult:
        return self.script.health.get(self.account.label, HealthResult(True, "ok"))

    async def get_limits_status(self) -> LimitsStatus:
        return LimitsStatus()

    async def close(self) -> None:
        self.script.closed.append(self.account.label)

    async def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        label = self.account.label
        self.script.calls.append((label, conversation, message))
        b = self.script.next(label)
        kind = b[0]
        if kind == "fail_before":
            raise b[1]
        if kind == "hang":
            await asyncio.Event().wait()
        if kind == "gate":
            await b[1].wait()
            b = ("ok", b[2])
        if kind == "fail_mid":
            for w in b[1].split(" "):
                yield TextDelta(w + " ")
                await asyncio.sleep(0)
            raise b[2]
        text = b[1].format(label=label)
        for i, w in enumerate(text.split(" ")):
            yield TextDelta(("" if i == 0 else " ") + w)
            await asyncio.sleep(0)
        yield RemoteRef(f"https://chat.example/{label}/{conversation.conversation_id}")
        yield Done(text)


@pytest.fixture
def script() -> Script:
    return Script()


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    s = Settings(
        data_dir=tmp_path / "data",
        active_n=2,
        acquire_timeout_s=2.0,
        reconcile_interval_s=0.05,
        cooldown_base_s=60,
        cooldown_max_s=3600,
        low_capacity_threshold=0,
        mass_cooldown_fraction=1.1,
        selectors_file=Path(__file__).resolve().parents[1] / "config" / "selectors.yaml",
        _env_file=None,  # type: ignore[call-arg]
    )
    s.ensure_dirs()
    return s


@pytest.fixture
async def db(settings: Settings):
    cipher = Cipher(decode_key(generate_key()))
    set_cipher(cipher)
    init_engine(settings.db_url)
    await create_all(settings.active_n)
    yield cipher
    await dispose_engine()
    set_cipher(None)


async def add_accounts(n: int, adapter: str = "browser", prefix: str = "acct-", status: str = AccountStatus.IDLE) -> list[int]:
    ids = []
    async with session_scope() as s:
        for i in range(n):
            a = Account(label=f"{prefix}{i + 1:02d}", email=f"{prefix}{i + 1}@example.com", adapter=adapter, status=status)
            s.add(a)
            await s.flush()
            ids.append(a.id)
    return ids


@pytest.fixture
def deps(script: Script) -> AdapterDeps:
    factory = lambda account, _deps: FakeAdapter(account, script)  # noqa: E731
    return AdapterDeps(store=MemoryStore(), factories={"browser": factory, "kimi_code": factory})


@pytest.fixture
def notifier() -> Notifier:
    return Notifier(throttle_s=0)


@pytest.fixture
async def pool(db, settings, deps, notifier):
    from reservoir.pool.manager import Pool

    p = Pool(settings, deps, notifier)
    yield p
    await p.stop()


__all__ = ["AdapterError", "FakeAdapter", "MemoryStore", "Script", "add_accounts"]
