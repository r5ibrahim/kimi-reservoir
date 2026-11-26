"""Kimi Code adapter against a mock of auth.kimi.com + api.kimi.com/coding/v1."""

import json
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs

import httpx
import pytest

from conftest import MemoryStore
from reservoir.adapters.base import (
    AccountHandle,
    ConversationRef,
    Done,
    HistoryItem,
    NeedsLogin,
    OutgoingMessage,
    PlanInactive,
    TextDelta,
    UsageLimited,
)
from reservoir.adapters.kimi_code import DEVICE_GRANT, KimiCodeAdapter, KimiCodeConfig, TokenInfo

CFG = KimiCodeConfig(oauth_host="https://auth.test", base_url="https://api.test/coding/v1", cli_version="9.9.9")


class FakeKimi:
    """Scriptable mock of the OAuth + coding API."""

    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.poll_script = ["authorization_pending", "slow_down", "ok"]
        self.refresh_status = 200
        self.chat_statuses: list[int] = []
        self.usages = {"usages": {"limit_5h": {"used_ratio": 0.25, "reset_time": "2026-11-26T15:00:00Z"},
                                  "limit_7d": {"used_ratio": 0.5, "reset_time": "2026-11-30T00:00:00Z"}}}
        self.valid_tokens = {"AT1"}
        self.n_tokens = 1

    def _token(self):
        self.n_tokens += 1
        at = f"AT{self.n_tokens}"
        self.valid_tokens.add(at)
        return {"access_token": at, "refresh_token": f"RT{self.n_tokens}", "expires_in": 3600,
                "scope": "kimi-code", "token_type": "Bearer"}

    def handler(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        path = req.url.path
        if path == "/api/oauth/device_authorization":
            return httpx.Response(200, json={"device_code": "DEV", "user_code": "ABCD-EFGH",
                                             "verification_uri": "https://auth.test/device",
                                             "verification_uri_complete": "https://auth.test/device?code=ABCD-EFGH",
                                             "expires_in": 600, "interval": 1})
        if path == "/api/oauth/token":
            form = {k: v[0] for k, v in parse_qs(req.content.decode()).items()}
            if form["grant_type"] == DEVICE_GRANT:
                step = self.poll_script.pop(0) if self.poll_script else "ok"
                if step == "ok":
                    return httpx.Response(200, json=self._token())
                return httpx.Response(400, json={"error": step})
            if form["grant_type"] == "refresh_token":
                if self.refresh_status != 200:
                    return httpx.Response(self.refresh_status, json={"error": "invalid_grant"})
                return httpx.Response(200, json=self._token())
        auth = req.headers.get("authorization", "").removeprefix("Bearer ")
        if path == "/coding/v1/usages":
            if auth not in self.valid_tokens:
                return httpx.Response(401, json={"error": {"message": "bad token"}})
            return httpx.Response(200, json=self.usages)
        if path == "/coding/v1/chat/completions":
            status = self.chat_statuses.pop(0) if self.chat_statuses else 200
            if auth not in self.valid_tokens:
                status = 401
            if status != 200:
                return httpx.Response(status, json={"error": {"message": f"status {status}"}})
            body = json.loads(req.content)
            assert body["stream"] is True and body["model"] == "kimi-for-coding"
            chunks = [{"choices": [{"delta": {"role": "assistant"}}]},
                      {"choices": [{"delta": {"reasoning_content": "thinking..."}}]},
                      {"choices": [{"delta": {"content": "def add(a, b):"}}]},
                      {"choices": [{"delta": {"content": " return a + b"}}]},
                      {"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5}}]
            sse = "".join(f"data: {json.dumps(c)}\n\n" for c in chunks) + "data: [DONE]\n\n"
            return httpx.Response(200, content=sse.encode(), headers={"content-type": "text/event-stream"})
        return httpx.Response(404)


async def _nosleep(_s):
    return None


def make(fake: FakeKimi, store: MemoryStore | None = None) -> tuple[KimiCodeAdapter, MemoryStore]:
    store = store or MemoryStore()
    acct = AccountHandle(id=7, label="code-07", email="x@y", adapter="kimi_code", device_id="dev-uuid-7")
    ad = KimiCodeAdapter(acct, store, CFG, transport=httpx.MockTransport(fake.handler), sleep=_nosleep)
    return ad, store


async def seed(store: MemoryStore, expires_in: float = 3600, at: str = "AT1"):
    await store.save_blob(7, TokenInfo(at, "RT1", time.time() + expires_in).to_json())


async def test_device_login_flow_matches_official_cli():
    fake = FakeKimi()
    ad, store = make(fake)
    prompts = []
    await ad.login_interactive(on_prompt=lambda url, code, exp: prompts.append((url, code, exp)))
    assert prompts == [("https://auth.test/device?code=ABCD-EFGH", "ABCD-EFGH", 600)]
    tok = TokenInfo.from_json(store.blobs[7])
    assert tok.access_token == "AT2" and tok.refresh_token == "RT2"
    first = fake.requests[0]
    assert parse_qs(first.content.decode()) == {"client_id": [CFG.client_id]}
    polls = [r for r in fake.requests if r.url.path == "/api/oauth/token"]
    assert len(polls) == 3
    # official CLI identity headers on every OAuth call
    h = first.headers
    assert h["x-msh-platform"] == "kimi_code_cli" and h["x-msh-version"] == "9.9.9"
    assert h["x-msh-device-id"] == "dev-uuid-7" and h["user-agent"] == "kimi-code-cli/9.9.9"
    for k in ("x-msh-device-name", "x-msh-device-model", "x-msh-os-version"):
        assert h[k]


async def test_device_login_denied_or_expired():
    fake = FakeKimi()
    fake.poll_script = ["access_denied"]
    ad, _ = make(fake)
    with pytest.raises(NeedsLogin):
        await ad.login_interactive()
    fake = FakeKimi()
    fake.poll_script = ["expired_token"]
    ad, _ = make(fake)
    with pytest.raises(NeedsLogin):
        await ad.login_interactive()


async def test_send_streams_content_and_skips_reasoning():
    fake = FakeKimi()
    ad, store = make(fake)
    await seed(store)
    ref = ConversationRef("conv1", history=[HistoryItem("system", "you code"), HistoryItem("user", "hi"),
                                            HistoryItem("assistant", "hello")])
    evs = [e async for e in ad.send(ref, OutgoingMessage("write add()"))]
    deltas = [e.text for e in evs if isinstance(e, TextDelta)]
    assert deltas == ["def add(a, b):", " return a + b"]
    done = evs[-1]
    assert isinstance(done, Done) and done.full_text == "def add(a, b): return a + b"
    assert done.usage["completion_tokens"] == 5
    body = json.loads([r for r in fake.requests if r.url.path.endswith("/chat/completions")][0].content)
    assert [m["role"] for m in body["messages"]] == ["system", "user", "assistant", "user"]
    assert body["prompt_cache_key"] == "conv1"


async def test_expiring_token_is_refreshed_before_use():
    fake = FakeKimi()
    ad, store = make(fake)
    await seed(store, expires_in=30)  # inside the 5-minute refresh margin
    _ = [e async for e in ad.send(ConversationRef("c"), OutgoingMessage("x"))]
    assert TokenInfo.from_json(store.blobs[7]).access_token == "AT2"
    assert any(b"grant_type=refresh_token" in r.content for r in fake.requests)


async def test_401_triggers_one_refresh_then_retry():
    fake = FakeKimi()
    ad, store = make(fake)
    await seed(store, at="STALE")
    evs = [e async for e in ad.send(ConversationRef("c"), OutgoingMessage("x"))]
    assert isinstance(evs[-1], Done)
    assert TokenInfo.from_json(store.blobs[7]).access_token == "AT2"


async def test_refresh_rejected_means_needs_login():
    fake = FakeKimi()
    fake.refresh_status = 401
    ad, store = make(fake)
    await seed(store, expires_in=10)
    with pytest.raises(NeedsLogin):
        _ = [e async for e in ad.send(ConversationRef("c"), OutgoingMessage("x"))]
    h = await ad.check_health()
    assert h.status == "needs_login" and not h.ok


async def test_no_token_needs_login():
    ad, _ = make(FakeKimi())
    with pytest.raises(NeedsLogin):
        await ad.start()


async def test_429_becomes_usage_limited_with_reset_from_usages():
    fake = FakeKimi()
    fake.chat_statuses = [429]
    fake.usages["usages"]["limit_5h"] = {"used_ratio": 1.0, "reset_time": "2026-11-26T15:00:00Z"}
    ad, store = make(fake)
    await seed(store)
    with pytest.raises(UsageLimited) as ei:
        _ = [e async for e in ad.send(ConversationRef("c"), OutgoingMessage("x"))]
    assert ei.value.reset_at == datetime(2026, 11, 26, 15, 0, tzinfo=UTC)


async def test_402_plan_inactive():
    fake = FakeKimi()
    fake.chat_statuses = [402]
    ad, store = make(fake)
    await seed(store)
    with pytest.raises(PlanInactive):
        _ = [e async for e in ad.send(ConversationRef("c"), OutgoingMessage("x"))]


async def test_limits_status_and_health():
    fake = FakeKimi()
    ad, store = make(fake)
    await seed(store)
    lim = await ad.get_limits_status()
    assert not lim.limited and lim.remaining_ratio == pytest.approx(0.5)
    assert (await ad.check_health()).status == "ok"
    fake.usages["usages"]["limit_7d"]["used_ratio"] = 1.0
    h = await ad.check_health()
    assert h.status == "usage_limited" and h.reset_at == datetime(2026, 11, 30, tzinfo=UTC)
    await ad.close()


async def test_token_is_encrypted_at_rest_in_db(db):
    from reservoir.crypto import get_cipher
    from reservoir.db import Account, session_scope
    from reservoir.pool.store import DbSessionStore

    async with session_scope() as s:
        s.add(Account(id=7, label="code-07", adapter="kimi_code"))
    store = DbSessionStore(get_cipher())
    await store.save_blob(7, TokenInfo("SECRET-AT", "SECRET-RT", time.time() + 60).to_json())
    async with session_scope() as s:
        raw = (await s.get(Account, 7)).session_blob
    assert b"SECRET" not in raw and raw.startswith(b"KRV1")
    assert TokenInfo.from_json(await store.load_blob(7)).access_token == "SECRET-AT"


def test_token_roundtrip():
    t = TokenInfo.from_response({"access_token": "a", "refresh_token": "r", "expires_in": 60})
    assert TokenInfo.from_json(t.to_json()) == t
    assert t.expires_at > time.time() + 50
    assert (datetime.now(UTC) + timedelta(seconds=1)) > datetime.now(UTC)
