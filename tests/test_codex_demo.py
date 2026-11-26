"""Codex adapter (mock auth.openai.com + chatgpt.com backend), Demo adapter, and web account management."""

import asyncio
import base64
import json
import time
from types import SimpleNamespace

import httpx
import pytest

from conftest import MemoryStore
from reservoir.adapters import AdapterDeps, adapter_for_model
from reservoir.adapters.base import (
    AccountHandle,
    ConversationRef,
    Done,
    HistoryItem,
    NeedsLogin,
    OutgoingMessage,
    Stalled,
    TextDelta,
    UsageLimited,
)
from reservoir.adapters.codex import CodexAdapter, CodexConfig, CodexTokens, jwt_claims
from reservoir.adapters.demo import DemoAdapter

CFG = CodexConfig(issuer="https://auth.test", base_url="https://chat.test/backend-api/codex", client_version="9.9.9")


def jwt(claims: dict) -> str:
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).rstrip(b"=").decode()  # noqa: E731
    return f"{enc({'alg': 'none'})}.{enc(claims)}.sig"


def id_token(email="me@example.com"):
    return jwt({"email": email, "https://api.openai.com/auth": {"chatgpt_account_id": "acc-123", "chatgpt_plan_type": "plus"}})


class FakeOpenAI:
    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.pending_polls = 2
        self.refresh_status = 200
        self.response_status: list[int] = []
        self.n = 0
        self.valid = set()

    def tokens(self):
        self.n += 1
        at = jwt({"exp": time.time() + 3600, "n": self.n})
        self.valid.add(at)
        return {"id_token": id_token(), "access_token": at, "refresh_token": f"rt-{self.n}"}

    def handler(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        p = req.url.path
        if p == "/api/accounts/deviceauth/usercode":
            assert json.loads(req.content) == {"client_id": CFG.client_id}
            return httpx.Response(200, json={"device_auth_id": "dev-1", "user_code": "ABCD-1234", "interval": "1"})
        if p == "/api/accounts/deviceauth/token":
            if self.pending_polls:
                self.pending_polls -= 1
                return httpx.Response(403, json={"error": "pending"})
            return httpx.Response(200, json={"authorization_code": "code-1", "code_verifier": "ver", "code_challenge": "ch"})
        if p == "/oauth/token":
            if req.headers["content-type"].startswith("application/x-www-form-urlencoded"):
                form = dict(x.split("=", 1) for x in req.content.decode().split("&"))
                assert form["grant_type"] == "authorization_code" and form["code_verifier"] == "ver"
                assert "deviceauth%2Fcallback" in form["redirect_uri"]
                return httpx.Response(200, json=self.tokens())
            body = json.loads(req.content)
            assert body["grant_type"] == "refresh_token" and body["client_id"] == CFG.client_id
            if self.refresh_status != 200:
                return httpx.Response(self.refresh_status, json={"error": {"code": "refresh_token_expired"}})
            return httpx.Response(200, json=self.tokens())
        auth = req.headers.get("authorization", "").removeprefix("Bearer ")
        if p == "/backend-api/codex/models":
            if auth not in self.valid:
                return httpx.Response(401)
            return httpx.Response(200, json={"models": [{"slug": "gpt-6.2-sol", "visibility": "list"}, {"slug": "x", "visibility": "hide"}]})
        if p == "/backend-api/codex/responses":
            status = self.response_status.pop(0) if self.response_status else 200
            if auth not in self.valid:
                status = 401
            if status == 429:
                return httpx.Response(429, json={"error": {"type": "usage_limit_reached", "resets_in_seconds": 600}})
            if status != 200:
                return httpx.Response(status, json={"error": {"message": "nope"}})
            body = json.loads(req.content)
            assert body["stream"] is True and body["store"] is False
            assert req.headers["chatgpt-account-id"] == "acc-123" and req.headers["originator"] == "codex_cli_rs"
            evs = [
                {"type": "response.created"},
                {"type": "response.output_text.delta", "delta": "Hello"},
                {"type": "response.output_text.delta", "delta": " world"},
                {"type": "response.completed", "response": {"usage": {"output_tokens": 2}}},
            ]
            sse = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in evs)
            return httpx.Response(200, content=sse.encode(), headers={
                "content-type": "text/event-stream", "x-codex-primary-used-percent": "42.0",
                "x-codex-primary-reset-at": str(int(time.time()) + 3600)})
        return httpx.Response(404)


async def _nosleep(_):
    return None


def codex(fake: FakeOpenAI, store=None):
    store = store or MemoryStore()
    a = CodexAdapter(AccountHandle(3, "codex-01", "", "codex"), store, CFG,
                     transport=httpx.MockTransport(fake.handler), sleep=_nosleep)
    return a, store


async def signed_in(fake):
    a, store = codex(fake)
    await a.login_interactive()
    return a, store


async def test_codex_device_login_like_official_cli():
    fake = FakeOpenAI()
    a, store = codex(fake)
    shown = []
    await a.login_interactive(on_prompt=lambda url, code, exp: shown.append((url, code)))
    assert shown == [("https://auth.test/codex/device", "ABCD-1234")]
    t = CodexTokens.from_json(store.blobs[3])
    assert t.account_id == "acc-123" and t.email == "me@example.com" and t.plan == "plus"
    assert t.expires_at > time.time()
    assert sum(r.url.path.endswith("deviceauth/token") for r in fake.requests) == 3


async def test_codex_device_login_not_enabled_message():
    fake = FakeOpenAI()
    orig = fake.handler
    fake.handler = lambda r: httpx.Response(404) if r.url.path.endswith("usercode") else orig(r)
    a, _ = codex(fake)
    with pytest.raises(Exception, match="Device-code sign-in is not enabled"):
        await a.login_interactive()


async def test_codex_streams_responses_api():
    fake = FakeOpenAI()
    a, _ = await signed_in(fake)
    ref = ConversationRef("conv-9", history=[HistoryItem("system", "be brief"), HistoryItem("user", "hi"),
                                             HistoryItem("assistant", "hey")], model="codex")
    evs = [e async for e in a.send(ref, OutgoingMessage("say hello"))]
    assert [e.text for e in evs if isinstance(e, TextDelta)] == ["Hello", " world"]
    assert isinstance(evs[-1], Done) and evs[-1].full_text == "Hello world"
    body = json.loads([r for r in fake.requests if r.url.path.endswith("/responses")][0].content)
    assert body["model"] == CFG.default_model  # "codex" alias -> account default model
    assert [i["role"] for i in body["input"]] == ["developer", "user", "assistant", "user"]
    assert body["input"][2]["content"][0]["type"] == "output_text"
    lim = await a.get_limits_status()
    assert lim.remaining_ratio == pytest.approx(0.58) and not lim.limited


async def test_codex_specific_model_passthrough():
    fake = FakeOpenAI()
    a, _ = await signed_in(fake)
    _ = [e async for e in a.send(ConversationRef("c", model="gpt-5.6-luna"), OutgoingMessage("x"))]
    body = json.loads([r for r in fake.requests if r.url.path.endswith("/responses")][0].content)
    assert body["model"] == "gpt-5.6-luna"


async def test_codex_usage_limit_and_401_refresh():
    fake = FakeOpenAI()
    a, store = await signed_in(fake)
    fake.response_status = [429]
    with pytest.raises(UsageLimited) as ei:
        _ = [e async for e in a.send(ConversationRef("c"), OutgoingMessage("x"))]
    assert ei.value.reset_at is not None
    # stale access token -> one refresh -> success
    t = CodexTokens.from_json(store.blobs[3])
    fake.valid.discard(t.access_token)
    evs = [e async for e in a.send(ConversationRef("c"), OutgoingMessage("x"))]
    assert evs[-1].full_text == "Hello world"
    assert CodexTokens.from_json(store.blobs[3]).refresh_token == "rt-2"


async def test_codex_expired_refresh_is_needs_login():
    fake = FakeOpenAI()
    a, store = await signed_in(fake)
    t = CodexTokens.from_json(store.blobs[3])
    t.expires_at = time.time() + 10
    await store.save_blob(3, t.to_json())
    a._tokens = None
    fake.refresh_status = 400
    with pytest.raises(NeedsLogin):
        await a.start()
    assert (await a.check_health()).status == "needs_login"


async def test_codex_health_lists_models():
    fake = FakeOpenAI()
    a, _ = await signed_in(fake)
    assert await a.list_models() == ["gpt-6.2-sol"]
    assert (await a.check_health()).status == "ok"
    await a.close()


def test_jwt_and_model_routing():
    assert jwt_claims(jwt({"exp": 5}))["exp"] == 5
    assert jwt_claims("garbage") == {}
    assert adapter_for_model("codex") == "codex"
    assert adapter_for_model("gpt-6.2-sol") == "codex"
    assert adapter_for_model("demo") == "demo"
    assert adapter_for_model("kimi-for-coding") == "kimi_code"
    assert adapter_for_model("kimi") == "browser"


# ------------------------------------------------------------------ demo adapter


async def test_demo_adapter_behaviours():
    store = MemoryStore()
    d = DemoAdapter(AccountHandle(1, "demo-01", "", "demo"), store, word_delay_s=0)
    with pytest.raises(NeedsLogin):
        await d.start()
    await d.login_interactive()
    await d.start()
    evs = [e async for e in d.send(ConversationRef("c"), OutgoingMessage("hello there"))]
    assert "demo-01" in evs[-1].full_text and 'You said: "hello there"' in evs[-1].full_text
    with pytest.raises(UsageLimited):
        _ = [e async for e in d.send(ConversationRef("c"), OutgoingMessage("/limit"))]
    with pytest.raises(Stalled):
        _ = [e async for e in d.send(ConversationRef("c"), OutgoingMessage("/stall x"))]
    with pytest.raises(NeedsLogin):
        _ = [e async for e in d.send(ConversationRef("c"), OutgoingMessage("/logout"))]
    assert (await d.check_health()).status == "needs_login"


# ------------------------------------------------------------------ web account management


@pytest.fixture
async def web(db, settings, notifier, tmp_path):
    from reservoir.api.app import create_app
    from reservoir.pool.manager import Pool
    from reservoir.router.router import Router
    from reservoir.vault import ProfileVault

    store = MemoryStore()
    deps = AdapterDeps(store=store, factories={"demo": lambda acc, _d: DemoAdapter(acc, store, word_delay_s=0)})
    rt = SimpleNamespace(deps=deps, vault=ProfileVault(tmp_path / "s", tmp_path / "r", db))
    pool = Pool(settings, deps, notifier)
    await pool.start(background=True)
    app = create_app(settings, pool=pool, router=Router(pool), manage_lifecycle=False, runtime=rt)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c, pool
    await pool.stop()


async def wait_job(c, job_id, timeout=10):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        j = (await c.get(f"/api/login-jobs/{job_id}")).json()
        if j["status"] in ("done", "failed") or asyncio.get_running_loop().time() > deadline:
            return j
        await asyncio.sleep(0.1)


async def wait_live(pool, n, timeout=5):
    deadline = asyncio.get_running_loop().time() + timeout
    while len(pool.live) < n:
        assert asyncio.get_running_loop().time() < deadline, "accounts never went live"
        await asyncio.sleep(0.05)


async def test_add_demo_accounts_from_web_and_chat(web):
    c, pool = web
    kinds = {a["kind"] for a in (await c.get("/api/adapters")).json()}
    assert kinds == {"browser", "kimi_code", "codex", "demo"}
    for _ in range(2):
        job = (await c.post("/api/accounts", json={"adapter": "demo"})).json()
        done = await wait_job(c, job["id"])
        assert done["status"] == "done", done
    labels = sorted(a["label"] for a in (await c.get("/api/pool")).json()["accounts"])
    assert labels == ["demo-01", "demo-02"]
    await wait_live(pool, 2)
    models = {m["id"]: m["accounts"] for m in (await c.get("/v1/models")).json()["data"]}
    assert models["demo"] == 2 and models["codex"] == 0
    r = await c.post("/v1/chat/completions", json={"model": "demo", "messages": [{"role": "user", "content": "hi"}]})
    assert r.status_code == 200 and "demo-0" in r.json()["choices"][0]["message"]["content"]
    # "/limit" makes every account that sees it hit a usage limit: the router tries each one
    # before any text arrives, then reports all_attempts_failed; both accounts end up cooling down.
    r = await c.post("/v1/chat/completions", json={"model": "demo", "messages": [{"role": "user", "content": "/limit"}]})
    assert r.status_code == 502 and r.json()["error"]["code"] == "all_attempts_failed"
    assert len(r.json()["error"]["attempts"]) == 2
    statuses = {a["status"] for a in (await c.get("/api/pool")).json()["accounts"]}
    assert statuses == {"cooling_down"}


async def test_test_relogin_patch_delete(web):
    c, pool = web
    job = (await c.post("/api/accounts", json={"adapter": "demo", "label": "demo-x", "email": "x@y.z"})).json()
    assert (await wait_job(c, job["id"]))["status"] == "done"
    await wait_live(pool, 1)
    t = (await c.post("/api/accounts/demo-x/test")).json()
    assert t["ok"] and "demo-x" in t["text"]
    assert (await c.post("/api/accounts", json={"adapter": "demo", "label": "demo-x"})).status_code == 409
    assert (await c.post("/api/accounts", json={"adapter": "nope"})).status_code == 400
    assert (await c.patch("/api/accounts/demo-x", json={"notes": "hello", "plan_tier": "free"})).json()["notes"] == "hello"
    rj = (await c.post("/api/accounts/demo-x/login", json={})).json()
    assert (await wait_job(c, rj["id"]))["status"] == "done"
    assert (await c.delete("/api/accounts/demo-x")).json() == {"deleted": "demo-x"}
    assert (await c.get("/api/pool")).json()["total"] == 0
    assert (await c.get("/accounts")).status_code == 200


async def test_demo_targeted_commands_only_hit_named_account():
    store = MemoryStore()
    a = DemoAdapter(AccountHandle(1, "demo-01", "", "demo"), store, word_delay_s=0)
    b = DemoAdapter(AccountHandle(2, "demo-02", "", "demo"), store, word_delay_s=0)
    with pytest.raises(UsageLimited):
        _ = [e async for e in a.send(ConversationRef("c"), OutgoingMessage("/limit demo-01 hi"))]
    evs = [e async for e in b.send(ConversationRef("c"), OutgoingMessage("/limit demo-01 hi"))]
    assert 'You said: "hi"' in evs[-1].full_text


async def test_unfinished_sign_in_keeps_account_for_retry(db, tmp_path):
    from reservoir.pool.accounts import add_account, get_account
    from reservoir.vault import ProfileVault

    class Expiring(DemoAdapter):
        async def login_interactive(self, on_prompt=None, **_kw):
            raise NeedsLogin("device code sign-in timed out (15 minutes)")

    store = MemoryStore()
    deps = AdapterDeps(store=store, factories={"codex": lambda acc, _d: Expiring(acc, store)})
    rt = SimpleNamespace(deps=deps, vault=ProfileVault(tmp_path / "s", tmp_path / "r", db))
    with pytest.raises(NeedsLogin):
        await add_account(rt, label="codex-01", email="", adapter="codex", on_status=lambda m: None)
    row = await get_account("codex-01")
    assert row is not None and row.status == "needs_login" and "not completed" in row.status_reason


async def test_unfinished_relogin_clears_in_progress_reason(db, tmp_path):
    from reservoir.db import Account, session_scope
    from reservoir.pool.accounts import get_account, relogin
    from reservoir.vault import ProfileVault

    class Expiring(DemoAdapter):
        async def login_interactive(self, on_prompt=None, **_kw):
            raise NeedsLogin("device code sign-in timed out (15 minutes)")

    async with session_scope() as s:
        s.add(Account(label="codex-02", adapter="codex", status="needs_login"))
    store = MemoryStore()
    deps = AdapterDeps(store=store, factories={"codex": lambda acc, _d: Expiring(acc, store)})
    rt = SimpleNamespace(deps=deps, vault=ProfileVault(tmp_path / "s", tmp_path / "r", db))
    with pytest.raises(NeedsLogin):
        await relogin(rt, "codex-02", on_status=lambda m: None)
    row = await get_account("codex-02")
    assert row.status == "needs_login" and row.status_reason.startswith("sign-in not completed")
