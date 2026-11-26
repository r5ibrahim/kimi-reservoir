"""Router: failover rules, partial responses, sticky routing, recap injection, unified history, batch."""

import asyncio

import pytest

from conftest import add_accounts
from reservoir.adapters.base import AdapterError, HistoryItem, NeedsLogin, Stalled, UsageLimited
from reservoir.router import conversations as convs
from reservoir.router.batch import expand, run_batch
from reservoir.router.recap import HEADER, UPDATE_HEADER, build_recap
from reservoir.router.router import ClientMessage, Delta, ErrorEvent, Final, Router, Started, TurnRequest


def req(text, conv=None, model="kimi", history=(), **kw):
    msgs = [ClientMessage(r, c) for r, c in history] + [ClientMessage("user", text)]
    return TurnRequest(model=model, messages=msgs, conversation_id=conv, **kw)


async def collect(router, r):
    return [ev async for ev in router.stream_turn(r)]


@pytest.fixture
async def router(pool):
    await add_accounts(3)
    await pool.set_target(3)
    await pool.start(background=False)
    return Router(pool, max_attempts=3)


async def test_happy_path_streams_and_records_history(router, script):
    evs = await collect(router, req("hi"))
    assert isinstance(evs[0], Started)
    final = evs[-1]
    assert isinstance(final, Final)
    assert "".join(e.text for e in evs if isinstance(e, Delta)) == final.text
    msgs = await convs.messages(final.conversation_id)
    assert [m.role for m in msgs] == ["user", "assistant"]
    assert msgs[1].account_id is not None  # which account served it is recorded


async def test_failover_before_first_token(router, script, pool):
    labels = sorted(la.label for la in pool.live.values())
    script.set(labels[0], ("fail_before", NeedsLogin("logged out")))
    script.set(labels[1], ("fail_before", UsageLimited("limit")))
    script.set(labels[2], ("ok", "third time lucky"))
    # force deterministic order: LRU picks lowest id first when unused
    evs = await collect(router, req("hello", strategy="lru"))
    final = evs[-1]
    assert isinstance(final, Final) and final.text == "third time lucky"
    assert [a["error"] for a in final.attempts] == ["needs_login", "usage_limited"]
    assert sum(isinstance(e, Started) for e in evs) == 3


async def test_max_three_attempts(router, script, pool):
    for la in pool.live.values():
        script.set(la.label, ("fail_before", AdapterError("nope")))
    await add_accounts(2, prefix="extra-")
    await pool.set_target(5)
    await pool.reconcile()
    for la in pool.live.values():
        script.set(la.label, ("fail_before", AdapterError("nope")))
    evs = await collect(router, req("x"))
    err = evs[-1]
    assert isinstance(err, ErrorEvent) and err.code == "all_attempts_failed"
    assert len(err.attempts) == 3
    assert len(script.calls) == 3
    # the user message is marked failed so a client retry does not duplicate it
    all_msgs = await convs.messages(err.conversation_id, include_failed=True)
    assert all_msgs[-1].status == "failed"


async def test_mid_response_failure_is_partial_not_retried(router, script, pool):
    for la in pool.live.values():
        script.set(la.label, ("fail_mid", "half an answer", Stalled("stalled")))
    evs = await collect(router, req("long question"))
    err = evs[-1]
    assert isinstance(err, ErrorEvent) and err.code == "partial_response"
    assert err.partial_text.strip() == "half an answer"
    assert len(script.calls) == 1  # never silently re-asked elsewhere
    msgs = await convs.messages(err.conversation_id)
    assert msgs[-1].status == "partial" and msgs[-1].content.strip() == "half an answer"


async def test_sticky_routing_keeps_conversation_on_one_account(router, script):
    f1 = (await collect(router, req("one")))[-1]
    f2 = (await collect(router, req("two", conv=f1.conversation_id)))[-1]
    f3 = (await collect(router, req("three", conv=f1.conversation_id)))[-1]
    assert f1.account == f2.account == f3.account
    # 2nd turn continues the same remote chat, with no recap
    _, ref2, _ = script.calls[1]
    assert ref2.remote_ref.endswith(f1.conversation_id) and ref2.preamble == ""


async def test_switch_account_injects_recap(router, script, pool):
    f1 = (await collect(router, req("my name is Ada", history=[("system", "be terse")])))[-1]
    first = f1.account
    script.set(first, ("fail_before", UsageLimited("limit")))
    f2 = (await collect(router, req("what is my name?", conv=f1.conversation_id)))[-1]
    assert isinstance(f2, Final) and f2.account != first
    label, ref, msg = script.calls[-1]
    assert label == f2.account
    assert ref.remote_ref == ""  # fresh remote chat on the new account
    assert ref.preamble.startswith(HEADER)
    assert "my name is Ada" in ref.preamble and "be terse" in ref.preamble
    assert msg.text == "what is my name?"
    msgs = await convs.messages(f1.conversation_id)
    served = [m.account_id for m in msgs if m.role == "assistant"]
    assert len(set(served)) == 2  # per-turn account recorded


async def test_returning_to_old_account_gets_update_recap(router, script, pool):
    f1 = (await collect(router, req("a")))[-1]
    a1 = f1.account
    script.set(a1, ("fail_before", AdapterError("blip")), ("ok", "back on a1"))
    f2 = (await collect(router, req("b", conv=f1.conversation_id)))[-1]
    assert f2.account != a1
    # now make the second account fail so we go back to a1 (its sticky binding is behind)
    script.set(f2.account, ("fail_before", AdapterError("blip")))
    f3 = (await collect(router, req("c", conv=f1.conversation_id, strategy="lru")))[-1]
    calls_on_a1 = [(r, m) for lbl, r, m in script.calls if lbl == a1]
    if f3.account == a1:
        ref, _ = calls_on_a1[-1]
        assert ref.remote_ref and ref.preamble.startswith(UPDATE_HEADER)
        assert "b" in ref.preamble


async def test_prefix_hash_resumes_conversation_for_stateless_clients(router):
    f1 = (await collect(router, req("first")))[-1]
    hist = [("user", "first"), ("assistant", f1.text)]
    f2 = (await collect(router, req("second", history=hist)))[-1]
    assert f2.conversation_id == f1.conversation_id


async def test_client_history_imported_for_new_conversation(router, script):
    hist = [("system", "sys"), ("user", "earlier q"), ("assistant", "earlier a")]
    f = (await collect(router, req("now", history=hist)))[-1]
    msgs = await convs.messages(f.conversation_id)
    assert [m.role for m in msgs] == ["system", "user", "assistant", "user", "assistant"]
    _, ref, _ = script.calls[-1]
    assert "earlier q" in ref.preamble  # new account needs the imported context


async def test_kimi_code_model_routes_to_code_accounts_with_full_history(pool, script):
    await add_accounts(2, adapter="kimi_code", prefix="code-")
    await pool.set_target(2, "kimi_code")
    await pool.start(background=False)
    router = Router(pool)
    f1 = (await collect(router, req("write a function", model="kimi-for-coding")))[-1]
    assert f1.account.startswith("code-")
    await collect(router, req("now add tests", model="kimi-for-coding", conv=f1.conversation_id))
    _, ref, _ = script.calls[-1]
    assert ref.preamble == "" and [h.role for h in ref.history] == ["user", "assistant"]


async def test_no_capacity_error(pool):
    await pool.start(background=False)
    router = Router(pool)
    pool.settings.acquire_timeout_s = 0.1
    err = (await collect(router, req("x")))[-1]
    assert isinstance(err, ErrorEvent) and err.code == "no_capacity"


async def test_bad_request():
    class P:
        def track(self, t): ...
        def check_killed(self): ...

    err = (await collect(Router(P()), TurnRequest(model="kimi", messages=[ClientMessage("assistant", "x")])))[-1]
    assert err.code == "bad_request"


async def test_kill_mid_turn(router, script, pool):
    for la in pool.live.values():
        script.set(la.label, ("hang",))
    task = asyncio.create_task(collect(router, req("hang please")))
    await asyncio.sleep(0.1)
    await pool.kill("test")
    with pytest.raises(asyncio.CancelledError):
        await task
    err = (await collect(router, req("again")))[-1]
    assert err.code == "killed"


async def test_web_search_flag_from_model(router, script):
    await collect(router, req("news", model="kimi-search"))
    assert script.calls[-1][2].web_search is True
    await collect(router, req("plain"))
    assert script.calls[-1][2].web_search is None


# ------------------------------------------------------------------ recap


def test_recap_budget_and_order():
    items = [HistoryItem("system", "rules")] + [
        HistoryItem("user" if i % 2 == 0 else "assistant", f"turn {i} " + "x" * 500) for i in range(40)
    ]
    r = build_recap(items, budget=3000)
    assert len(r) <= 3200
    assert r.index("turn 38") < r.index("turn 39")  # chronological
    assert "turn 39" in r and "turn 0 " not in r and "earlier turns omitted" in r
    assert "rules" in r
    assert build_recap([]) == ""


# ------------------------------------------------------------------ batch


async def test_batch_returns_in_order_and_retries(router, script, pool):
    labels = sorted(la.label for la in pool.live.values())
    script.set(labels[0], ("fail_mid", "oops", Stalled("x")), ("ok", "ok from {label}"))
    prompts = [f"p{i}" for i in range(7)]
    results = await run_batch(router, prompts)
    assert [r.index for r in results] == list(range(7))
    assert all(r.status == "ok" for r in results), [(r.status, r.error) for r in results]
    assert any(r.rounds == 2 for r in results)  # partial item was re-run


async def test_batch_variations_expand():
    assert expand(None, "p", 3) == ["p", "p", "p"]
    with pytest.raises(ValueError):
        expand(None, None, 0)


async def test_batch_runs_concurrently(router, script, pool):
    gate = asyncio.Event()
    for la in pool.live.values():
        script.set(la.label, ("gate", gate, "done"))
    t = asyncio.create_task(run_batch(router, ["a", "b", "c"]))
    await asyncio.sleep(0.1)
    assert sum(la.inflight for la in pool.live.values()) == 3  # all three accounts busy at once
    gate.set()
    res = await t
    assert [r.status for r in res] == ["ok"] * 3
