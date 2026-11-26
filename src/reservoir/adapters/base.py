"""The session-adapter interface every account backend implements.

An adapter wraps ONE account's legitimate logged-in session. It never handles passwords,
never solves challenges: on any challenge / logout it raises NeedsLogin and the pool takes
the account out of rotation.
"""

from __future__ import annotations

import abc
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

# --------------------------------------------------------------------------- errors


class AdapterError(Exception):
    """Transient failure (network, error banner, unexpected page). Router may retry elsewhere."""

    code = "adapter_error"


class NeedsLogin(AdapterError):
    """Session logged out, expired, or a challenge/verification page appeared."""

    code = "needs_login"


class UsageLimited(AdapterError):
    """The service reported a usage limit. reset_at is None when no time was shown."""

    code = "usage_limited"

    def __init__(self, message: str = "usage limit reached", reset_at: datetime | None = None):
        super().__init__(message)
        self.reset_at = reset_at


class Stalled(AdapterError):
    """Response stopped progressing before completion."""

    code = "stalled"


class PlanInactive(AdapterError):
    """Subscription / plan not active (HTTP 402 etc.). Account gets disabled."""

    code = "plan_inactive"


# --------------------------------------------------------------------------- data


@dataclass
class Attachment:
    name: str
    path: Path | None = None  # local file to upload
    url: str = ""  # remote file produced by the model
    mime: str = ""


@dataclass
class Citation:
    url: str
    title: str = ""


@dataclass
class OutgoingMessage:
    text: str
    attachments: list[Attachment] = field(default_factory=list)
    web_search: bool | None = None  # None = leave the site's toggle as is


@dataclass
class HistoryItem:
    role: Literal["system", "user", "assistant"]
    content: str


@dataclass
class ConversationRef:
    """What an adapter needs to know about the conversation it is serving.

    remote_ref: adapter-specific handle for an existing remote chat on THIS account
                (browser: the kimi.com chat URL). Empty means start a fresh remote chat.
    history:    the master history (excluding the new message). Stateless adapters
                (Kimi Code) send it in full; the browser adapter only uses it through `preamble`.
    preamble:   text the router wants prepended to the first message of a fresh remote chat
                (the condensed recap after a failover). Empty when not needed.
    """

    conversation_id: str
    remote_ref: str = ""
    history: list[HistoryItem] = field(default_factory=list)
    preamble: str = ""
    model: str = ""
    options: dict[str, Any] = field(default_factory=dict)


@dataclass
class TextDelta:
    text: str
    type: Literal["delta"] = "delta"


@dataclass
class RemoteRef:
    """Adapter learned/created the remote chat handle (e.g. new chat URL)."""

    ref: str
    type: Literal["remote_ref"] = "remote_ref"


@dataclass
class Done:
    full_text: str
    citations: list[Citation] = field(default_factory=list)
    files: list[Attachment] = field(default_factory=list)
    usage: dict[str, Any] = field(default_factory=dict)
    type: Literal["done"] = "done"


StreamEvent = TextDelta | RemoteRef | Done


@dataclass
class HealthResult:
    ok: bool
    status: Literal["ok", "needs_login", "usage_limited", "error"]
    detail: str = ""
    reset_at: datetime | None = None


@dataclass
class LimitsStatus:
    limited: bool = False
    reset_at: datetime | None = None
    remaining_ratio: float | None = None  # 0..1, None if unknown
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class AccountHandle:
    """The subset of the DB row an adapter needs. Decoupled from SQLAlchemy."""

    id: int
    label: str
    email: str
    adapter: str
    session_path: str | None = None
    session_blob: bytes | None = None
    device_id: str | None = None


class SessionStore(abc.ABC):
    """Persists an adapter's (encrypted) session material. Implemented by the pool."""

    @abc.abstractmethod
    async def save_blob(self, account_id: int, blob: bytes) -> None: ...

    @abc.abstractmethod
    async def load_blob(self, account_id: int) -> bytes | None: ...


# --------------------------------------------------------------------------- interface


class SessionAdapter(abc.ABC):
    kind: str = ""
    #: model names this adapter can serve
    models: tuple[str, ...] = ()

    def __init__(self, account: AccountHandle):
        self.account = account

    @abc.abstractmethod
    async def login_interactive(self) -> None:
        """Let the human complete login (headed window / device page). Persist the session."""

    async def start(self) -> None:  # noqa: B027
        """Warm up for live use (open context / ensure token fresh). Default: nothing."""

    @abc.abstractmethod
    async def check_health(self) -> HealthResult:
        """Lightweight: is the session still logged in?"""

    @abc.abstractmethod
    def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        """Send one user turn; yield deltas, maybe a RemoteRef, and finally exactly one Done.

        Raises NeedsLogin / UsageLimited / Stalled / AdapterError.
        """

    @abc.abstractmethod
    async def get_limits_status(self) -> LimitsStatus: ...

    @abc.abstractmethod
    async def close(self) -> None:
        """Release resources and persist (seal) the session."""
