"""FastAPI gateway: OpenAI-compatible front door, batch endpoint, admin API, chat UI and dashboard."""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import mimetypes
import re
import secrets
import time
import uuid
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import delete, select

from ..adapters import ADAPTER_KINDS, ADAPTER_LABELS
from ..adapters.base import Attachment
from ..db import Account, Event, Message, init_engine, session_scope
from ..db.models import AccountStatus
from ..logging_setup import setup_logging
from ..pool import leases as lease_ops
from ..pool.manager import Pool
from ..pool.scheduling import NoCapacity, Strategy
from ..router import conversations as convs
from ..router.batch import expand, run_batch
from ..router.router import ClientMessage, Delta, ErrorEvent, Final, Router, Started, TurnRequest
from ..settings import Settings, get_settings
from .login_jobs import LoginJobs

log = logging.getLogger(__name__)
STATIC = Path(__file__).parent / "static"
MODELS = [
    ("kimi", "browser", "kimi.com chat"),
    ("kimi-search", "browser", "kimi.com chat, web search requested"),
    ("kimi-for-coding", "kimi_code", "Kimi Code"),
    ("codex", "codex", "ChatGPT / Codex (default model of the account)"),
    ("demo", "demo", "Simulated replies for testing"),
]
NO_CACHE = {"Cache-Control": "no-cache"}
ERROR_STATUS = {
    "bad_request": 400,
    "killed": 503,
    "no_capacity": 503,
    "all_attempts_failed": 502,
    "partial_response": 502,
}


# ----------------------------------------------------------------------------- schemas


class ChatRequest(BaseModel):
    model: str = "kimi"
    messages: list[dict[str, Any]]
    stream: bool = False
    temperature: float | None = None
    top_p: float | None = None
    max_tokens: int | None = None
    user: str | None = None
    conversation_id: str | None = None
    web_search: bool | None = None

    model_config = {"extra": "allow"}


class BatchRequest(BaseModel):
    model: str = "kimi"
    prompts: list[str] | None = None
    prompt: str | None = None
    variations: int = 0
    system: str = ""
    concurrency: int | None = Field(default=None, ge=1, le=256)
    temperature: float | None = None
    max_tokens: int | None = None


class ScaleRequest(BaseModel):
    n: int = Field(ge=0, le=1000)
    adapter: str = "browser"


class KillRequest(BaseModel):
    reason: str = "manual kill (API)"


class LeaseRequest(BaseModel):
    k: int = Field(ge=1)
    ttl_s: int = Field(default=3600, ge=10)
    holder: str = ""
    note: str = ""


class AddAccountRequest(BaseModel):
    adapter: str
    label: str = ""
    email: str = ""
    plan_tier: str = ""
    method: str = "device"  # codex: device | browser


class ReloginRequest(BaseModel):
    method: str = "device"


class TestRequest(BaseModel):
    prompt: str = "Reply with one short sentence confirming you are working."


class PatchAccountRequest(BaseModel):
    email: str | None = None
    plan_tier: str | None = None
    notes: str | None = None
    tags: list[str] | None = None
    max_inflight: int | None = Field(default=None, ge=1, le=8)


class RenewRequest(BaseModel):
    ttl_s: int = Field(default=3600, ge=10)


# ----------------------------------------------------------------------------- helpers


def _flatten_content(content: Any, uploads: Path, attachments: list[Attachment]) -> str:
    """OpenAI content (str or parts) -> text; image/file parts are saved as attachments."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    texts: list[str] = []
    for part in content:
        t = part.get("type")
        if t in ("text", "input_text"):
            texts.append(part.get("text", ""))
        elif t == "image_url":
            url = (part.get("image_url") or {}).get("url", "")
            att = _save_data_uri(url, None, uploads)
            if att:
                attachments.append(att)
        elif t in ("file", "input_file"):
            f = part.get("file") or part
            att = _save_data_uri(f.get("file_data", ""), f.get("filename"), uploads)
            if att:
                attachments.append(att)
    return "\n".join(x for x in texts if x)


_DATA_RE = re.compile(r"^data:(?P<mime>[\w/+.-]+)?(;[^,]*)?;base64,(?P<b64>.*)$", re.S)


def _save_data_uri(uri: str, filename: str | None, uploads: Path) -> Attachment | None:
    m = _DATA_RE.match(uri or "")
    if not m:
        if uri:
            log.warning("ignoring non-data-URI attachment (remote URLs are not fetched)")
        return None
    mime = m.group("mime") or "application/octet-stream"
    try:
        data = base64.b64decode(m.group("b64"), validate=False)
    except (binascii.Error, ValueError):
        raise HTTPException(400, "attachment is not valid base64") from None
    name = Path(filename).name if filename else f"upload{mimetypes.guess_extension(mime) or ''}"
    d = uploads / uuid.uuid4().hex
    d.mkdir(parents=True, exist_ok=True)
    p = d / name
    p.write_bytes(data)
    return Attachment(name=name, path=p, mime=mime)


def _chunk(cid: str, model: str, delta: dict, finish: str | None = None, extra: dict | None = None) -> str:
    obj: dict[str, Any] = {
        "id": cid,
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    if extra:
        obj["reservoir"] = extra
    return f"data: {json.dumps(obj, ensure_ascii=False)}\n\n"


def _error_body(ev: ErrorEvent) -> dict:
    return {
        "error": {
            "type": "reservoir_error",
            "code": ev.code,
            "message": ev.message,
            "partial_text": ev.partial_text,
            "account": ev.account,
            "attempts": ev.attempts,
            "conversation_id": ev.conversation_id,
        }
    }


# ----------------------------------------------------------------------------- app


def create_app(
    settings: Settings | None = None,
    *,
    pool: Pool | None = None,
    router: Router | None = None,
    manage_lifecycle: bool = True,
    runtime: Any = None,
) -> FastAPI:
    settings = settings or get_settings()
    state: dict[str, Any] = {"pool": pool, "router": router, "runtime": runtime, "jobs": None}

    def _jobs() -> LoginJobs:
        if state["jobs"] is None:
            if state["runtime"] is None:
                raise HTTPException(503, "runtime not ready")
            state["jobs"] = LoginJobs(state["runtime"], on_change=lambda: state["pool"] and state["pool"].kick())
        return state["jobs"]

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if manage_lifecycle:
            setup_logging(settings.log_level)
            if not settings.bind_is_safe:
                raise RuntimeError("Refusing to serve on a non-loopback address without RESERVOIR_API_TOKEN")
            settings.ensure_dirs()
            try:
                from ..db.migrate import upgrade

                upgrade(url=settings.db_url)
            except FileNotFoundError:
                from ..db import create_all

                init_engine(settings.db_url)
                await create_all(settings.active_n)
            init_engine(settings.db_url)
            from ..runtime import build_runtime

            rt = build_runtime(settings)
            state["runtime"] = rt
            p = Pool(settings, rt.deps, rt.notifier)
            await p.start()
            state["pool"] = p
            state["router"] = Router(
                p, strategy=settings.routing_strategy, max_attempts=settings.max_attempts,
                recap_budget=settings.recap_char_budget,
            )
            log.info("gateway ready on http://%s:%s  (chat: /ui  accounts: /accounts  dashboard: /dashboard)",
                     settings.host, settings.port)
        try:
            yield
        finally:
            if state["jobs"] is not None:
                await state["jobs"].stop()
            if manage_lifecycle:
                with suppress(Exception):
                    await state["pool"].stop()
                with suppress(Exception):
                    await state["runtime"].browser_runtime.stop()
                from ..db import dispose_engine

                await dispose_engine()

    app = FastAPI(title="kimi-reservoir", version="0.1.0", lifespan=lifespan)
    uploads = settings.runtime_dir / "uploads"

    def get_pool() -> Pool:
        p = state["pool"]
        if p is None:
            raise HTTPException(503, "pool not ready")
        return p

    def get_router() -> Router:
        r = state["router"]
        if r is None:
            raise HTTPException(503, "router not ready")
        return r

    async def auth(authorization: str | None = Header(default=None)) -> None:
        if not settings.api_token:
            return
        expected = f"Bearer {settings.api_token}"
        if not authorization or not secrets.compare_digest(authorization, expected):
            raise HTTPException(401, "missing or bad bearer token", headers={"WWW-Authenticate": "Bearer"})

    # ------------------------------------------------------------------ front door

    @app.get("/healthz")
    async def healthz() -> dict:
        p = state["pool"]
        return {"ok": True, "killed": bool(p and p.killed)}

    @app.get("/v1/models", dependencies=[Depends(auth)])
    async def models() -> dict:
        counts: dict[str, int] = {}
        p = state["pool"]
        if p is not None:
            for v in p.views.values():
                if v.status not in ("disabled",):
                    counts[v.adapter] = counts.get(v.adapter, 0) + 1
        data = [
            {"id": m, "object": "model", "owned_by": "kimi-reservoir", "adapter": a, "description": d,
             "accounts": counts.get(a, 0)}
            for m, a, d in MODELS
        ]
        if counts.get("codex"):
            data.append({"id": settings.codex_model, "object": "model", "owned_by": "kimi-reservoir",
                         "adapter": "codex", "description": "ChatGPT / Codex", "accounts": counts["codex"]})
        return {"object": "list", "data": data}

    def _turn_request(body: ChatRequest, conv_header: str | None, lease: str | None, strategy: str | None) -> TurnRequest:
        attachments: list[Attachment] = []
        msgs: list[ClientMessage] = []
        for i, m in enumerate(body.messages):
            role = m.get("role", "user")
            if role == "developer":
                role = "system"
            if role not in ("system", "user", "assistant"):
                continue  # tool messages etc. are not supported by the chat backends
            is_last = i == len(body.messages) - 1
            text = _flatten_content(m.get("content"), uploads, attachments if is_last else [])
            msgs.append(ClientMessage(role, text))
        if strategy and strategy not in Strategy.ALL:
            raise HTTPException(400, f"unknown strategy {strategy}")
        options = {k: v for k, v in (("temperature", body.temperature), ("top_p", body.top_p),
                                      ("max_tokens", body.max_tokens)) if v is not None}
        return TurnRequest(
            model=body.model,
            messages=msgs,
            conversation_id=conv_header or body.conversation_id,
            lease_id=lease,
            strategy=strategy,
            web_search=body.web_search,
            attachments=attachments,
            options=options,
        )

    @app.post("/v1/chat/completions", dependencies=[Depends(auth)])
    async def chat_completions(
        body: ChatRequest,
        request: Request,
        x_conversation_id: str | None = Header(default=None),
        x_reservoir_lease: str | None = Header(default=None),
        x_reservoir_strategy: str | None = Header(default=None),
    ):
        router = get_router()
        pool = get_pool()
        treq = _turn_request(body, x_conversation_id, x_reservoir_lease, x_reservoir_strategy)
        queue: asyncio.Queue = asyncio.Queue()

        async def produce() -> None:
            try:
                async for ev in router.stream_turn(treq):
                    await queue.put(ev)
            except asyncio.CancelledError:
                await queue.put(ErrorEvent(treq.conversation_id, "killed", "turn cancelled (kill switch)"))
            except Exception as exc:  # pragma: no cover - defensive
                log.exception("router crashed")
                await queue.put(ErrorEvent(treq.conversation_id, "internal_error", type(exc).__name__))
            finally:
                await queue.put(None)

        producer = asyncio.create_task(produce())
        pool.track(producer)
        first = await queue.get()
        cid = f"chatcmpl-{uuid.uuid4().hex[:24]}"

        if isinstance(first, ErrorEvent) or first is None:
            ev = first or ErrorEvent(None, "internal_error", "no events")
            return JSONResponse(_error_body(ev), status_code=ERROR_STATUS.get(ev.code, 500))
        assert isinstance(first, Started)
        headers = {"X-Conversation-Id": first.conversation_id, "X-Reservoir-Account": first.account}

        if not body.stream:
            last: Any = first
            while (ev := await queue.get()) is not None:
                last = ev
            if isinstance(last, ErrorEvent):
                return JSONResponse(_error_body(last), status_code=ERROR_STATUS.get(last.code, 500), headers=headers)
            assert isinstance(last, Final)
            headers["X-Reservoir-Account"] = last.account
            return JSONResponse(
                {
                    "id": cid,
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": body.model,
                    "choices": [
                        {"index": 0, "message": {"role": "assistant", "content": last.text}, "finish_reason": "stop"}
                    ],
                    "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
                    "reservoir": {
                        "conversation_id": last.conversation_id,
                        "account": last.account,
                        "message_id": last.message_id,
                        "citations": last.citations,
                        "files": last.files,
                        "attempts": last.attempts,
                    },
                },
                headers=headers,
            )

        async def sse():
            try:
                yield _chunk(cid, body.model, {"role": "assistant"})
                while True:
                    try:
                        ev = await asyncio.wait_for(queue.get(), timeout=15)
                    except TimeoutError:
                        yield ": keep-alive\n\n"
                        continue
                    if ev is None:
                        break
                    if isinstance(ev, Delta):
                        yield _chunk(cid, body.model, {"content": ev.text})
                    elif isinstance(ev, Started):
                        continue  # a failover happened before any text: invisible to the client
                    elif isinstance(ev, Final):
                        yield _chunk(cid, body.model, {}, "stop", {
                            "conversation_id": ev.conversation_id, "account": ev.account,
                            "message_id": ev.message_id, "citations": ev.citations, "files": ev.files,
                            "attempts": ev.attempts,
                        })
                    elif isinstance(ev, ErrorEvent):
                        yield f"data: {json.dumps(_error_body(ev), ensure_ascii=False)}\n\n"
                yield "data: [DONE]\n\n"
            finally:
                if not producer.done():
                    producer.cancel()

        return StreamingResponse(sse(), media_type="text/event-stream", headers={**headers, "Cache-Control": "no-cache"})

    @app.post("/v1/batch", dependencies=[Depends(auth)])
    async def batch(body: BatchRequest, x_reservoir_lease: str | None = Header(default=None)) -> dict:
        router = get_router()
        try:
            prompts = expand(body.prompts, body.prompt, body.variations)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None
        opts = {k: v for k, v in (("temperature", body.temperature), ("max_tokens", body.max_tokens)) if v is not None}
        task = asyncio.current_task()
        if task:
            get_pool().track(task)
        results = await run_batch(router, prompts, model=body.model, system=body.system, lease_id=x_reservoir_lease,
                                  concurrency=body.concurrency, options=opts)
        return {"results": [asdict(r) for r in results],
                "ok": sum(r.status == "ok" for r in results), "failed": sum(r.status != "ok" for r in results)}

    # ------------------------------------------------------------------ admin

    @app.get("/api/pool", dependencies=[Depends(auth)])
    async def pool_state() -> dict:
        return await get_pool().snapshot()

    @app.post("/api/pool/scale", dependencies=[Depends(auth)])
    async def pool_scale(body: ScaleRequest) -> dict:
        if body.adapter not in ADAPTER_KINDS:
            raise HTTPException(400, f"adapter must be one of {', '.join(ADAPTER_KINDS)}")
        await get_pool().set_target(body.n, body.adapter)
        return {"ok": True, "adapter": body.adapter, "n": body.n}

    @app.post("/api/pool/reconcile", dependencies=[Depends(auth)])
    async def pool_reconcile() -> dict:
        get_pool().kick()
        return {"ok": True}

    @app.post("/api/kill", dependencies=[Depends(auth)])
    async def kill(body: KillRequest | None = None) -> dict:
        await get_pool().kill((body or KillRequest()).reason)
        return {"ok": True, "killed": True}

    @app.post("/api/resume", dependencies=[Depends(auth)])
    async def resume() -> dict:
        await get_pool().resume()
        return {"ok": True, "killed": False}

    @app.get("/api/leases", dependencies=[Depends(auth)])
    async def leases_list(all: bool = False) -> list[dict]:
        return await lease_ops.list_leases(include_released=all)

    @app.post("/api/leases", dependencies=[Depends(auth)])
    async def leases_create(body: LeaseRequest) -> dict:
        try:
            return await get_pool().lease(body.k, body.ttl_s, body.holder, body.note)
        except NoCapacity as exc:
            raise HTTPException(409, str(exc)) from None

    @app.post("/api/leases/{lease_id}/renew", dependencies=[Depends(auth)])
    async def leases_renew(lease_id: str, body: RenewRequest) -> dict:
        try:
            exp = await lease_ops.renew_lease(lease_id, body.ttl_s)
        except KeyError:
            raise HTTPException(404, "lease not found or released") from None
        return {"id": lease_id, "expires_at": exp.isoformat()}

    @app.delete("/api/leases/{lease_id}", dependencies=[Depends(auth)])
    async def leases_release(lease_id: str) -> dict:
        ok = await lease_ops.release_lease(lease_id)
        await get_pool().refresh_views()
        get_pool().kick()
        return {"released": ok}

    async def _account_id(label: str) -> int:
        async with session_scope() as s:
            aid = (await s.execute(select(Account.id).where(Account.label == label))).scalar_one_or_none()
        if aid is None:
            raise HTTPException(404, f"no account {label}")
        return aid

    # ------------------------------------------------------------------ account management (web UI)

    @app.get("/api/adapters", dependencies=[Depends(auth)])
    async def adapters() -> list[dict]:
        methods = {"codex": ["device", "browser"], "kimi_code": ["device"], "browser": ["window"], "demo": ["instant"]}
        return [{"kind": k, "label": ADAPTER_LABELS[k], "methods": methods[k]} for k in ADAPTER_KINDS]

    @app.post("/api/accounts", dependencies=[Depends(auth)])
    async def account_add(body: AddAccountRequest) -> dict:
        if body.adapter not in ADAPTER_KINDS:
            raise HTTPException(400, f"adapter must be one of {', '.join(ADAPTER_KINDS)}")
        label = body.label.strip() or await _next_label(body.adapter)
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", label):
            raise HTTPException(400, "label: letters, digits, . _ - only (max 64)")
        async with session_scope() as s:
            if (await s.execute(select(Account.id).where(Account.label == label))).first():
                raise HTTPException(409, f"label {label} already exists")
        job = _jobs().start_add(label=label, email=body.email.strip(), adapter=body.adapter,
                                plan_tier=body.plan_tier, method=body.method)
        return job.view()

    async def _next_label(adapter: str) -> str:
        prefix = {"browser": "kimi", "kimi_code": "kimicode", "codex": "codex", "demo": "demo"}[adapter]
        async with session_scope() as s:
            labels = set((await s.execute(select(Account.label))).scalars().all())
        n = 1
        while f"{prefix}-{n:02d}" in labels:
            n += 1
        return f"{prefix}-{n:02d}"

    @app.get("/api/login-jobs/{job_id}", dependencies=[Depends(auth)])
    async def login_job(job_id: str) -> dict:
        job = _jobs().get(job_id)
        if job is None:
            raise HTTPException(404, "no such login job")
        return job.view()

    @app.post("/api/accounts/{label}/login", dependencies=[Depends(auth)])
    async def account_relogin(label: str, body: ReloginRequest | None = None) -> dict:
        await _account_id(label)
        async with session_scope() as s:
            adapter = (await s.execute(select(Account.adapter).where(Account.label == label))).scalar_one()
        job = _jobs().start_relogin(label=label, adapter=adapter, method=(body or ReloginRequest()).method)
        return job.view()

    @app.post("/api/accounts/{label}/test", dependencies=[Depends(auth)])
    async def account_test(label: str, body: TestRequest | None = None) -> dict:
        aid = await _account_id(label)
        async with session_scope() as s:
            adapter = (await s.execute(select(Account.adapter).where(Account.label == label))).scalar_one()
        model = {"browser": "kimi", "kimi_code": "kimi-for-coding", "codex": "codex", "demo": "demo"}[adapter]
        prompt = (body or TestRequest()).prompt
        t0 = time.monotonic()
        out = await get_router().complete_turn(TurnRequest(
            model=model, messages=[ClientMessage("user", prompt)], pin_account_id=aid,
            task_label=f"test message ({label})",
        ))
        took = round(time.monotonic() - t0, 2)
        if isinstance(out, Final):
            return {"ok": True, "label": label, "text": out.text, "seconds": took, "conversation_id": out.conversation_id}
        return {"ok": False, "label": label, "error": out.code, "message": out.message,
                "partial_text": out.partial_text, "seconds": took}

    @app.patch("/api/accounts/{label}", dependencies=[Depends(auth)])
    async def account_patch(label: str, body: PatchAccountRequest) -> dict:
        await _account_id(label)
        fields = body.model_dump(exclude_none=True)
        async with session_scope() as s:
            row = (await s.execute(select(Account).where(Account.label == label))).scalar_one()
            for k, v in fields.items():
                setattr(row, k, v)
        await get_pool().refresh_views()
        get_pool().kick()
        return {"label": label, **fields}

    @app.delete("/api/accounts/{label}", dependencies=[Depends(auth)])
    async def account_delete(label: str) -> dict:
        aid = await _account_id(label)
        pool = get_pool()
        if aid in pool.live:
            await pool._sleep(aid, drain=True)
        async with session_scope() as s:
            await s.execute(delete(Account).where(Account.id == aid))
        if state["runtime"] is not None:
            state["runtime"].vault.delete(label)
        await pool.refresh_views()
        await pool.notifier.record("account_removed", label)
        return {"deleted": label}

    @app.post("/api/accounts/{label}/health", dependencies=[Depends(auth)])
    async def account_health(label: str) -> dict:
        res = await get_pool().check_account(await _account_id(label))
        return {"label": label, **asdict(res), "reset_at": res.reset_at.isoformat() if res.reset_at else None}

    @app.post("/api/accounts/{label}/{action}", dependencies=[Depends(auth)])
    async def account_action(label: str, action: str) -> dict:
        if action not in ("enable", "disable"):
            raise HTTPException(404)
        aid = await _account_id(label)
        status = AccountStatus.IDLE if action == "enable" else AccountStatus.DISABLED
        async with session_scope() as s:
            row = await s.get(Account, aid)
            row.status, row.status_reason = status, "" if action == "enable" else "disabled from dashboard"
            if action == "enable":
                row.cooldown_until, row.consecutive_errors = None, 0
        await get_pool().refresh_views()
        get_pool().kick()
        return {"label": label, "status": status}

    @app.get("/api/events", dependencies=[Depends(auth)])
    async def events(limit: int = 100) -> list[dict]:
        async with session_scope() as s:
            rows = (await s.execute(select(Event).order_by(Event.id.desc()).limit(min(limit, 1000)))).scalars().all()
        return [{"ts": e.ts.isoformat(), "kind": e.kind, "detail": e.detail, "account_id": e.account_id} for e in rows]

    @app.get("/api/conversations", dependencies=[Depends(auth)])
    async def conversations(limit: int = 100) -> list[dict]:
        return await convs.list_conversations(limit)

    @app.get("/api/conversations/{conv_id}", dependencies=[Depends(auth)])
    async def conversation(conv_id: str) -> dict:
        c = await convs.get_conversation(conv_id)
        if c is None:
            raise HTTPException(404)
        async with session_scope() as s:
            rows = (
                await s.execute(
                    select(Message, Account.label)
                    .outerjoin(Account, Account.id == Message.account_id)
                    .where(Message.conversation_id == conv_id)
                    .order_by(Message.seq)
                )
            ).all()
        return {
            "id": c.id, "title": c.title, "model": c.model,
            "messages": [
                {"seq": m.seq, "role": m.role, "content": m.content, "status": m.status, "account": label,
                 "citations": m.citations, "attachments": m.attachments, "attempts": m.attempts,
                 "created_at": m.created_at.isoformat() if m.created_at else None}
                for m, label in rows
            ],
        }

    # ------------------------------------------------------------------ pages

    @app.get("/", include_in_schema=False)
    async def root() -> RedirectResponse:
        return RedirectResponse("/ui")

    @app.get("/ui", include_in_schema=False)
    async def ui() -> FileResponse:
        return FileResponse(STATIC / "chat.html", headers=NO_CACHE)

    @app.get("/accounts", include_in_schema=False)
    async def accounts_page() -> FileResponse:
        return FileResponse(STATIC / "accounts.html", headers=NO_CACHE)

    @app.get("/dashboard", include_in_schema=False)
    async def dashboard() -> FileResponse:
        return FileResponse(STATIC / "dashboard.html", headers=NO_CACHE)

    @app.get("/static/{name}", include_in_schema=False)
    async def static(name: str) -> FileResponse:
        p = (STATIC / name).resolve()
        if p.parent != STATIC.resolve() or not p.exists():
            raise HTTPException(404)
        return FileResponse(p, headers=NO_CACHE)

    return app
