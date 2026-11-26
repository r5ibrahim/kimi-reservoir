"""Demo adapter: simulated accounts for trying the reservoir with no real accounts.

Nothing leaves your machine. Replies stream word by word. Put a command in your message to
watch the reservoir react. Add an account label to aim it at one account only
(e.g. "/limit demo-01 hello"); without a label it hits whichever account serves the turn.
  /limit [label]   usage limit (cooldown 2 min)  -> the turn fails over to another account
  /logout [label]  logged out (needs_login)      -> fails over; the Accounts page shows "Sign in"
  /error [label]   transient site error          -> fails over
  /stall           the reply stalls half way     -> partial_response error (never silently retried)
  /slow            a long, slow reply (watch "current task" on the dashboard)
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

from .base import (
    AccountHandle,
    AdapterError,
    ConversationRef,
    Done,
    HealthResult,
    LimitsStatus,
    NeedsLogin,
    OutgoingMessage,
    RemoteRef,
    SessionAdapter,
    SessionStore,
    Stalled,
    StreamEvent,
    TextDelta,
    UsageLimited,
)

REPLIES = [
    "Here is a simulated answer from {label}. In a real setup this text would come from the account's own session.",
    "{label} speaking. The router picked me for this turn; your history lives in your own database.",
    "Demo reply via {label}: everything you see here exercises the real router, pool and database.",
]


class DemoAdapter(SessionAdapter):
    kind = "demo"
    models = ("demo",)

    def __init__(self, account: AccountHandle, store: SessionStore, word_delay_s: float = 0.04):
        super().__init__(account)
        self.store = store
        self.word_delay_s = word_delay_s

    async def login_interactive(self, on_prompt=None, **_kw) -> None:
        if on_prompt is not None:
            res = on_prompt("", None, None)
            if asyncio.iscoroutine(res):
                await res
        await asyncio.sleep(0.5)  # pretend a login happened
        await self.store.save_blob(self.account.id, json.dumps({"demo": True, "at": time.time()}).encode())

    async def start(self) -> None:
        if not await self.store.load_blob(self.account.id):
            raise NeedsLogin("demo account has no session; log in again")

    async def check_health(self) -> HealthResult:
        if not await self.store.load_blob(self.account.id):
            return HealthResult(False, "needs_login", "no demo session")
        return HealthResult(True, "ok")

    async def get_limits_status(self) -> LimitsStatus:
        return LimitsStatus(remaining_ratio=1.0)

    async def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        text = message.text.strip()
        await asyncio.sleep(0.3)
        hits = {}
        for cmd in ("limit", "logout", "error"):
            m = re.search(rf"/{cmd}(?:\s+([A-Za-z0-9._-]+-\d+))?", text)
            if m:
                hits[cmd] = m.group(1) is None or m.group(1) == self.account.label
                text = text.replace(m.group(0), "").strip()
        if hits.get("limit"):
            raise UsageLimited("demo usage limit", reset_at=datetime.now(UTC) + timedelta(minutes=2))
        if hits.get("logout"):
            await self.store.save_blob(self.account.id, b"")
            raise NeedsLogin("demo account was logged out")
        if hits.get("error"):
            raise AdapterError("demo: something went wrong")
        reply = random.choice(REPLIES).format(label=self.account.label)
        if conversation.preamble:
            reply += " (I received a recap of the earlier conversation, so I can continue it.)"
        echo = text.replace("/slow", "").replace("/stall", "").strip()
        if echo:
            reply += f' You said: "{echo[:200]}".'
        if message.attachments:
            reply += " Attached: " + ", ".join(a.name for a in message.attachments) + "."
        if message.web_search:
            reply += " (Web search was requested.)"
        words = reply.split(" ")
        delay = self.word_delay_s * (6 if "/slow" in text else 1)
        if "/slow" in text:
            words = words * 4
        out: list[str] = []
        for i, w in enumerate(words):
            if "/stall" in text and i == len(words) // 2:
                raise Stalled("demo: reply stalled")
            piece = ("" if i == 0 else " ") + w
            out.append(piece)
            yield TextDelta(piece)
            await asyncio.sleep(delay)
        yield RemoteRef(f"demo://{self.account.label}/{conversation.conversation_id}")
        yield Done("".join(out))

    async def close(self) -> None:
        return None
