"""Front door: OpenAI-compatible chat completions (SSE + JSON), batch, admin, auth."""

import json

import httpx
import pytest

from conftest import add_accounts
from reservoir.adapters.base import AdapterError, Stalled
from reservoir.api.app import create_app
from reservoir.router.router import Router


@pytest.fixture
async def client(pool, settings):
    await add_accounts(2)
    await pool.start(background=False)
    app = create_app(settings, pool=pool, router=Router(pool), manage_lifecycle=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


def sse_payloads(text: str) -> list:
    out = []
    for line in text.splitlines():
        if line.startswith("data: "):
            p = line[6:]
            out.append(p if p == "[DONE]" else json.loads(p))
    return out


async def test_models(client):
    r = await client.get("/v1/models")
    ids = {m["id"] for m in r.json()["data"]}
    assert {"kimi", "kimi-search", "kimi-for-coding", "codex", "demo"} <= ids


async def test_streaming_completion(client):
    body = {"model": "kimi", "stream": True, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    conv = r.headers["x-conversation-id"]
    assert r.headers["x-reservoir-account"].startswith("acct-")
    p = sse_payloads(r.text)
    assert p[-1] == "[DONE]"
    assert p[0]["choices"][0]["delta"] == {"role": "assistant"}
    text = "".join(x["choices"][0]["delta"].get("content", "") for x in p[:-1] if "choices" in x)
    assert text.startswith("hello from acct-")
    final = p[-2]
    assert final["choices"][0]["finish_reason"] == "stop"
    assert final["reservoir"]["conversation_id"] == conv
    assert final["object"] == "chat.completion.chunk"


async def test_non_streaming_and_conversation_header(client):
    body = {"model": "kimi", "messages": [{"role": "user", "content": "one"}]}
    r1 = await client.post("/v1/chat/completions", json=body)
    j = r1.json()
    assert j["object"] == "chat.completion"
    assert j["choices"][0]["message"]["role"] == "assistant"
    conv = j["reservoir"]["conversation_id"]
    body["messages"] = [{"role": "user", "content": "two"}]
    r2 = await client.post("/v1/chat/completions", json=body, headers={"X-Conversation-Id": conv})
    assert r2.json()["reservoir"]["conversation_id"] == conv
    assert r2.json()["reservoir"]["account"] == j["reservoir"]["account"]  # sticky
    hist = (await client.get(f"/api/conversations/{conv}")).json()
    assert [m["role"] for m in hist["messages"]] == ["user", "assistant", "user", "assistant"]
    assert all(m["account"] for m in hist["messages"] if m["role"] == "assistant")


async def test_partial_response_error_in_stream(client, script):
    for i in (1, 2):
        script.set(f"acct-0{i}", ("fail_mid", "some partial", Stalled("stalled")))
    body = {"model": "kimi", "stream": True, "messages": [{"role": "user", "content": "q"}]}
    r = await client.post("/v1/chat/completions", json=body)
    p = sse_payloads(r.text)
    errs = [x for x in p if isinstance(x, dict) and "error" in x]
    assert errs and errs[0]["error"]["code"] == "partial_response"
    assert errs[0]["error"]["partial_text"].strip() == "some partial"
    assert p[-1] == "[DONE]"


async def test_all_failed_before_output_returns_502(client, script):
    for i in (1, 2):
        script.set(f"acct-0{i}", ("fail_before", AdapterError("x")))
    r = await client.post("/v1/chat/completions", json={"model": "kimi", "messages": [{"role": "user", "content": "q"}]})
    assert r.status_code in (502, 503)
    assert r.json()["error"]["code"] in ("all_attempts_failed", "no_capacity")


async def test_killed_returns_503_and_dashboard_api(client, pool):
    assert (await client.post("/api/kill", json={"reason": "t"})).json()["killed"] is True
    r = await client.post("/v1/chat/completions", json={"model": "kimi", "messages": [{"role": "user", "content": "q"}]})
    assert r.status_code == 503 and r.json()["error"]["code"] == "killed"
    snap = (await client.get("/api/pool")).json()
    assert snap["killed"] and snap["live"] == 0
    await client.post("/api/resume")
    await pool.reconcile()
    assert (await client.get("/api/pool")).json()["live"] == 2


async def test_scale_lease_and_account_actions(client, pool):
    assert (await client.post("/api/pool/scale", json={"n": 1})).status_code == 200
    assert pool.targets["browser"] == 1
    lease = (await client.post("/api/leases", json={"k": 1, "ttl_s": 600, "holder": "t"})).json()
    assert len(lease["account_ids"]) == 1
    assert (await client.post("/api/leases", json={"k": 5})).status_code == 409
    assert (await client.get("/api/leases")).json()[0]["id"] == lease["id"]
    assert (await client.delete(f"/api/leases/{lease['id']}")).json()["released"]
    assert (await client.post("/api/accounts/acct-01/disable")).json()["status"] == "disabled"
    assert (await client.post("/api/accounts/acct-01/enable")).json()["status"] == "idle"
    h = (await client.post("/api/accounts/acct-02/health")).json()
    assert h["status"] == "ok"
    assert (await client.post("/api/accounts/nope/health")).status_code == 404


async def test_batch_endpoint(client):
    r = await client.post("/v1/batch", json={"model": "kimi", "prompts": ["a", "b", "c"]})
    j = r.json()
    assert [x["index"] for x in j["results"]] == [0, 1, 2] and j["ok"] == 3


async def test_lease_header_routes_to_leased_accounts(client):
    lease = (await client.post("/api/leases", json={"k": 1, "ttl_s": 600})).json()
    r = await client.post(
        "/v1/chat/completions",
        json={"model": "kimi", "messages": [{"role": "user", "content": "q"}]},
        headers={"X-Reservoir-Lease": lease["id"]},
    )
    snap = (await client.get("/api/pool")).json()
    leased_label = next(a["label"] for a in snap["accounts"] if a["id"] == lease["account_ids"][0])
    assert r.json()["reservoir"]["account"] == leased_label


async def test_file_attachment_parts(client, script):
    import base64

    data = base64.b64encode(b"col1,col2\n1,2\n").decode()
    body = {"model": "kimi", "messages": [{"role": "user", "content": [
        {"type": "text", "text": "summarise"},
        {"type": "file", "file": {"filename": "t.csv", "file_data": f"data:text/csv;base64,{data}"}},
    ]}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    _, _, msg = script.calls[-1]
    assert msg.text == "summarise" and msg.attachments[0].name == "t.csv"
    assert msg.attachments[0].path.read_bytes().startswith(b"col1")


async def test_auth_token_required_when_configured(pool, settings):
    await pool.start(background=False)
    settings.api_token = "s3cret"
    app = create_app(settings, pool=pool, router=Router(pool), manage_lifecycle=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert (await c.get("/v1/models")).status_code == 401
        assert (await c.get("/v1/models", headers={"Authorization": "Bearer wrong"})).status_code == 401
        assert (await c.get("/v1/models", headers={"Authorization": "Bearer s3cret"})).status_code == 200
        assert (await c.get("/healthz")).status_code == 200


async def test_ui_pages_served(client):
    assert "Reservoir chat" in (await client.get("/ui")).text
    assert "dashboard" in (await client.get("/dashboard")).text
    assert (await client.get("/static/common.js")).status_code == 200
    assert (await client.get("/static/..%2Fapp.py")).status_code == 404
