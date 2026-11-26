"""SQLAlchemy models. Portable between SQLite and Postgres (no dialect-specific types)."""

from __future__ import annotations

import enum
import uuid
from datetime import UTC, datetime

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(UTC)


def new_id() -> str:
    return uuid.uuid4().hex


class Base(DeclarativeBase):
    pass


class AccountStatus(enum.StrEnum):
    ACTIVE = "active"  # live: in the active set, context open / token warm
    IDLE = "idle"  # healthy but dormant on disk
    COOLING_DOWN = "cooling_down"
    NEEDS_LOGIN = "needs_login"
    DISABLED = "disabled"


class AdapterKind(enum.StrEnum):
    BROWSER = "browser"
    KIMI_CODE = "kimi_code"


class Account(Base):
    __tablename__ = "accounts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    label: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    email: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    adapter: Mapped[str] = mapped_column(String(16), nullable=False)
    # browser: path of the encrypted profile archive; kimi_code: unused (blob below)
    session_path: Mapped[str | None] = mapped_column(String(512))
    # kimi_code: AES-GCM encrypted token JSON
    session_blob: Mapped[bytes | None] = mapped_column(LargeBinary)
    device_id: Mapped[str | None] = mapped_column(String(64))
    plan_tier: Mapped[str] = mapped_column(String(32), default="")
    status: Mapped[str] = mapped_column(String(16), default=AccountStatus.IDLE, index=True)
    status_reason: Mapped[str] = mapped_column(String(255), default="")
    cooldown_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cooldown_strikes: Mapped[int] = mapped_column(Integer, default=0)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_health_check: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_health_ok: Mapped[bool | None] = mapped_column(Boolean)
    last_needs_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    msgs_today: Mapped[int] = mapped_column(Integer, default=0)
    msgs_month: Mapped[int] = mapped_column(Integer, default=0)
    usage_day: Mapped[str] = mapped_column(String(10), default="")  # YYYY-MM-DD the counter belongs to
    usage_month: Mapped[str] = mapped_column(String(7), default="")  # YYYY-MM
    remaining_ratio: Mapped[float | None] = mapped_column(Float)  # 0..1 from get_limits_status
    error_count: Mapped[int] = mapped_column(Integer, default=0)
    consecutive_errors: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str] = mapped_column(Text, default="")
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    current_task: Mapped[str] = mapped_column(String(255), default="")
    is_live: Mapped[bool] = mapped_column(Boolean, default=False)
    max_inflight: Mapped[int | None] = mapped_column(Integer)  # per-account override
    tags: Mapped[list] = mapped_column(JSON, default=list)
    notes: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class PoolState(Base):
    """Singleton row (id=1): runtime knobs shared between CLI and server."""

    __tablename__ = "pool_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    # Live browser contexts (the RAM-heavy part).
    target_active_n: Mapped[int] = mapped_column(Integer, default=20)
    # Warm Kimi Code token sessions (cheap: no browser).
    target_active_code_n: Mapped[int] = mapped_column(Integer, default=20)
    # Targets for any other adapter type, e.g. {"codex": 5, "demo": 3}.
    targets_json: Mapped[dict] = mapped_column(JSON, default=dict)
    kill_switch: Mapped[bool] = mapped_column(Boolean, default=False)
    kill_reason: Mapped[str] = mapped_column(String(255), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class Lease(Base):
    __tablename__ = "leases"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    holder: Mapped[str] = mapped_column(String(128), default="")
    note: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    accounts: Mapped[list[LeaseAccount]] = relationship(
        back_populates="lease", cascade="all, delete-orphan", lazy="selectin"
    )


class LeaseAccount(Base):
    __tablename__ = "lease_accounts"

    lease_id: Mapped[str] = mapped_column(ForeignKey("leases.id", ondelete="CASCADE"), primary_key=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"), primary_key=True)

    lease: Mapped[Lease] = relationship(back_populates="accounts")


class Conversation(Base):
    __tablename__ = "conversations"

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    title: Mapped[str] = mapped_column(String(255), default="")
    model: Mapped[str] = mapped_column(String(64), default="kimi")
    sticky_account_id: Mapped[int | None] = mapped_column(ForeignKey("accounts.id", ondelete="SET NULL"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class ConversationBinding(Base):
    """Which remote chat on which account carries (part of) a conversation."""

    __tablename__ = "conversation_bindings"
    __table_args__ = (UniqueConstraint("conversation_id", "account_id"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    conversation_id: Mapped[str] = mapped_column(ForeignKey("conversations.id", ondelete="CASCADE"), index=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"))
    remote_ref: Mapped[str] = mapped_column(String(512), default="")  # e.g. kimi.com chat URL
    synced_seq: Mapped[int] = mapped_column(Integer, default=0)  # last message seq the remote chat has seen
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_used_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (
        UniqueConstraint("conversation_id", "seq"),
        Index("ix_messages_prefix_hash", "prefix_hash"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    conversation_id: Mapped[str] = mapped_column(ForeignKey("conversations.id", ondelete="CASCADE"))
    seq: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)  # system|user|assistant
    content: Mapped[str] = mapped_column(Text, default="")
    attachments: Mapped[list] = mapped_column(JSON, default=list)  # [{name, url|path, mime}]
    citations: Mapped[list] = mapped_column(JSON, default=list)  # [{title, url}]
    account_id: Mapped[int | None] = mapped_column(ForeignKey("accounts.id", ondelete="SET NULL"))
    status: Mapped[str] = mapped_column(String(16), default="complete")  # complete|partial|failed
    attempts: Mapped[list] = mapped_column(JSON, default=list)  # [{account_id, error}]
    # sha256 over the (role, content) history up to and including this message.
    prefix_hash: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Event(Base):
    """Audit log of status changes, notifications, admin actions (never secrets)."""

    __tablename__ = "events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    account_id: Mapped[int | None] = mapped_column(ForeignKey("accounts.id", ondelete="SET NULL"))
    kind: Mapped[str] = mapped_column(String(32))
    detail: Mapped[str] = mapped_column(Text, default="")
