"""Router: one logical turn -> one real account, with sticky routing and safe failover.

Failover rule:
  * failure BEFORE any response text arrived  -> retry on a different account (max_attempts total)
  * failure AFTER text started streaming      -> stop, report `partial_response` with the partial
                                                 text; never silently re-ask another account.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import asdict, dataclass, field
from typing import Any

from ..adapters import adapter_for_model
from ..adapters.base import (
    AdapterError,
    Attachment,
    ConversationRef,
    Done,
    HistoryItem,
    OutgoingMessage,
    RemoteRef,
    TextDelta,
)
from ..pool.manager import KilledError, Pool
from ..pool.scheduling import NoCapacity, Strategy
from . import conversations as convs
from .recap import build_recap

log = logging.getLogger(__name__)

#: adapters that receive the full history on every turn (no remote chat state, no recap needed)
STATELESS_KINDS = {"kimi_code", "codex"}


# ----------------------------------------------------------------------------- request / events


@dataclass
class ClientMessage:
    role: str
    content: str


@dataclass
class TurnRequest:
    model: str
    messages: list[ClientMessage]  # full client view; the last one must be the new user message
    conversation_id: str | None = None
    lease_id: str | None = None
    strategy: str | None = None
    web_search: bool | None = None
    attachments: list[Attachment] = field(default_factory=list)
    options: dict[str, Any] = field(default_factory=dict)
    task_label: str = ""
    #: route only to this account (account test button); no failover
    pin_account_id: int | None = None


@dataclass
class Started:
    conversation_id: str
    account: str
    attempt: int
    type: str = "started"


@dataclass
class Delta:
    text: str
    type: str = "delta"


@dataclass
class Final:
    conversation_id: str
    message_id: int
    account: str
    text: str
    citations: list[dict] = field(default_factory=list)
    files: list[dict] = field(default_factory=list)
    attempts: list[dict] = field(default_factory=list)
    type: str = "final"


@dataclass
class ErrorEvent:
    conversation_id: str | None
    code: str  # partial_response | no_capacity | all_attempts_failed | killed | bad_request
    message: str
    partial_text: str = ""
    account: str = ""
    attempts: list[dict] = field(default_factory=list)
    type: str = "error"


RouterEvent = Started | Delta | Final | ErrorEvent


class BadRequest(ValueError):
    pass


# ----------------------------------------------------------------------------- router


class Router:
    def __init__(
        self, pool: Pool, *, strategy: str = Strategy.STICKY, max_attempts: int = 3, recap_budget: int = 6000
    ):
        if strategy not in Strategy.ALL:
            raise ValueError(f"unknown strategy {strategy}")
        self.pool = pool
        self.strategy = strategy
        self.max_attempts = max_attempts
        self.recap_budget = recap_budget
        self._conv_locks: dict[str, asyncio.Lock] = {}

    def _lock(self, conv_id: str) -> asyncio.Lock:
        return self._conv_locks.setdefault(conv_id, asyncio.Lock())

    async def _resolve_conversation(self, req: TurnRequest) -> tuple[str, str]:
        """Return (conversation_id, new_user_text); imports client history for new conversations."""
        if not req.messages or req.messages[-1].role != "user":
            raise BadRequest("the last message must have role 'user'")
        new_text = req.messages[-1].content
        prior = [(m.role, m.content) for m in req.messages[:-1] if m.role in ("system", "user", "assistant")]

        conv_id = req.conversation_id
        if conv_id and await convs.get_conversation(conv_id):
            return conv_id, new_text
        if not conv_id:
            conv_id = await convs.find_by_prefix(convs.history_hash(prior)) if prior else None
            if conv_id:
                return conv_id, new_text
        c = await convs.create_conversation(req.model, conv_id)
        for role, content in prior:  # first contact: the client's history becomes the master history
            await convs.append_message(c.id, role, content)
        return c.id, new_text

    async def stream_turn(self, req: TurnRequest) -> AsyncIterator[RouterEvent]:
        task = asyncio.current_task()
        if task is not None:
            self.pool.track(task)
        try:
            self.pool.check_killed()
            conv_id, text = await self._resolve_conversation(req)
        except KilledError as exc:
            yield ErrorEvent(None, "killed", str(exc))
            return
        except BadRequest as exc:
            yield ErrorEvent(None, "bad_request", str(exc))
            return

        async with self._lock(conv_id):
            async for ev in self._turn(conv_id, text, req):
                yield ev

    async def _turn(self, conv_id: str, text: str, req: TurnRequest) -> AsyncIterator[RouterEvent]:
        kind = adapter_for_model(req.model)
        web_search = True if req.model == "kimi-search" else req.web_search
        strategy = req.strategy or self.strategy
        conv = await convs.get_conversation(conv_id)
        sticky_id = conv.sticky_account_id if conv else None

        prior = await convs.messages(conv_id)
        last_seq = prior[-1].seq if prior else 0
        user_msg = await convs.append_message(
            conv_id,
            "user",
            text,
            attachments=[{"name": a.name, "mime": a.mime} for a in req.attachments],
        )
        message = OutgoingMessage(text=text, attachments=req.attachments, web_search=web_search)

        attempts: list[dict] = []
        tried: set[int] = set()
        for attempt in range(1, (1 if req.pin_account_id else self.max_attempts) + 1):
            try:
                acquire = self.pool.acquire(
                    kind=kind,
                    strategy=strategy,
                    sticky_id=sticky_id,
                    exclude=tried,
                    lease_id=req.lease_id,
                    task_label=req.task_label or f"conv {conv_id[:8]}",
                    only_id=req.pin_account_id,
                    timeout=10 if req.pin_account_id else None,
                )
                async with acquire as la:
                    tried.add(la.id)
                    ref = await self._conversation_ref(conv_id, la.id, kind, prior, last_seq, req)
                    yield Started(conv_id, la.label, attempt)
                    sent: list[str] = []
                    remote_ref = ""
                    done: Done | None = None
                    try:
                        async with aclosing(la.adapter.send(ref, message)) as stream:
                            async for ev in stream:
                                self.pool.check_killed()
                                if isinstance(ev, TextDelta):
                                    sent.append(ev.text)
                                    yield Delta(ev.text)
                                elif isinstance(ev, RemoteRef):
                                    remote_ref = ev.ref
                                elif isinstance(ev, Done):
                                    done = ev
                        if done is None:
                            raise AdapterError("adapter ended without a final message")
                    except (KilledError, asyncio.CancelledError):
                        partial = "".join(sent)
                        if partial:
                            await convs.append_message(
                                conv_id, "assistant", partial, account_id=la.id, status="partial"
                            )
                        raise
                    except Exception as exc:  # adapter failure
                        await self.pool.record_failure(la.id, exc)
                        code = getattr(exc, "code", "adapter_error")
                        attempts.append(
                            {
                                "account": la.label,
                                "account_id": la.id,
                                "error": code,
                                "detail": str(exc)[:300],
                            }
                        )
                        partial = "".join(sent)
                        if partial:
                            await convs.append_message(
                                conv_id,
                                "assistant",
                                partial,
                                account_id=la.id,
                                status="partial",
                                attempts=attempts,
                            )
                            yield ErrorEvent(
                                conv_id,
                                "partial_response",
                                f"account failed mid-response ({code}); partial text returned, not retried",
                                partial_text=partial,
                                account=la.label,
                                attempts=attempts,
                            )
                            return
                        log.info(
                            "conv %s attempt %d on %s failed before output (%s); failing over",
                            conv_id[:8],
                            attempt,
                            la.label,
                            code,
                        )
                        continue

                    # success ---------------------------------------------------------
                    streamed = "".join(sent)
                    final_text = done.full_text or streamed
                    hash_text = streamed if (streamed and not final_text.startswith(streamed)) else final_text
                    msg = await convs.append_message(
                        conv_id,
                        "assistant",
                        final_text,
                        account_id=la.id,
                        citations=[asdict(c) for c in done.citations],
                        attachments=[{"name": f.name, "url": f.url} for f in done.files],
                        attempts=attempts,
                        hash_content=hash_text,
                    )
                    await convs.upsert_binding(conv_id, la.id, remote_ref, msg.seq)
                    await convs.set_sticky(conv_id, la.id)
                    await self.pool.record_success(la.id)
                    yield Final(
                        conv_id,
                        msg.id,
                        la.label,
                        final_text,
                        citations=[asdict(c) for c in done.citations],
                        files=[{"name": f.name, "url": f.url} for f in done.files],
                        attempts=attempts,
                    )
                    return
            except KilledError as exc:
                await convs.set_message_status(user_msg.id, "failed", attempts)
                yield ErrorEvent(conv_id, "killed", str(exc), attempts=attempts)
                return
            except NoCapacity as exc:
                await convs.set_message_status(user_msg.id, "failed", attempts)
                code = "all_attempts_failed" if attempts else "no_capacity"
                yield ErrorEvent(conv_id, code, str(exc), attempts=attempts)
                return

        await convs.set_message_status(user_msg.id, "failed", attempts)
        yield ErrorEvent(
            conv_id,
            "all_attempts_failed",
            f"{len(attempts)} accounts failed before responding",
            attempts=attempts,
        )

    async def _conversation_ref(
        self,
        conv_id: str,
        account_id: int,
        kind: str,
        prior: list[convs.StoredMessage],
        last_seq: int,
        req: TurnRequest,
    ) -> ConversationRef:
        history = convs.to_history(prior)
        if kind in STATELESS_KINDS:
            # Stateless API: send the whole master history, exactly like the official CLIs do.
            return ConversationRef(conv_id, history=history, model=req.model, options=req.options)
        binding = await convs.get_binding(conv_id, account_id)
        if binding and binding.remote_ref:
            if binding.synced_seq >= last_seq:
                return ConversationRef(
                    conv_id, remote_ref=binding.remote_ref, history=history, options=req.options
                )
            missed = [HistoryItem(m.role, m.content) for m in prior if m.seq > binding.synced_seq]  # type: ignore[arg-type]
            return ConversationRef(
                conv_id,
                remote_ref=binding.remote_ref,
                history=history,
                options=req.options,
                preamble=build_recap(missed, self.recap_budget, update=True),
            )
        return ConversationRef(
            conv_id,
            history=history,
            options=req.options,
            preamble=build_recap(history, self.recap_budget) if history else "",
        )

    async def complete_turn(self, req: TurnRequest) -> Final | ErrorEvent:
        last: Final | ErrorEvent | None = None
        async for ev in self.stream_turn(req):
            if isinstance(ev, (Final, ErrorEvent)):
                last = ev
        assert last is not None
        return last
