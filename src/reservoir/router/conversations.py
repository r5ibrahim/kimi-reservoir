"""Master conversation history (lives in OUR database, not in any Kimi account)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from sqlalchemy import select

from ..adapters.base import HistoryItem
from ..db import Conversation, ConversationBinding, Message, session_scope
from ..db.models import utcnow

GENESIS = "0" * 64


def chain_hash(prev: str, role: str, content: str) -> str:
    h = hashlib.sha256()
    h.update(prev.encode())
    h.update(b"\x1f")
    h.update(role.encode())
    h.update(b"\x1f")
    h.update(content.strip().encode())
    return h.hexdigest()


def history_hash(items: list[tuple[str, str]]) -> str:
    """Hash of a client-sent message list, comparable with Message.prefix_hash."""
    h = GENESIS
    for role, content in items:
        h = chain_hash(h, role, content)
    return h


@dataclass
class StoredMessage:
    id: int
    seq: int
    role: str
    content: str
    account_id: int | None
    status: str


async def get_conversation(conv_id: str) -> Conversation | None:
    async with session_scope() as s:
        return await s.get(Conversation, conv_id)


async def create_conversation(model: str, conv_id: str | None = None, title: str = "") -> Conversation:
    async with session_scope() as s:
        c = Conversation(model=model, title=title[:255])
        if conv_id:
            c.id = conv_id
        s.add(c)
        await s.flush()
        return c


async def find_by_prefix(prefix: str) -> str | None:
    """Conversation whose latest non-failed message has this chain hash."""
    if prefix == GENESIS:
        return None
    async with session_scope() as s:
        rows = (
            await s.execute(
                select(Message.conversation_id, Message.seq)
                .where(Message.prefix_hash == prefix, Message.status != "failed")
                .order_by(Message.id.desc())
            )
        ).all()
        for conv_id, seq in rows:
            later = (
                await s.execute(
                    select(Message.id).where(
                        Message.conversation_id == conv_id, Message.seq > seq, Message.status != "failed"
                    ).limit(1)
                )
            ).first()
            if later is None:
                return conv_id
    return None


async def messages(conv_id: str, include_failed: bool = False) -> list[StoredMessage]:
    async with session_scope() as s:
        q = select(Message).where(Message.conversation_id == conv_id).order_by(Message.seq)
        if not include_failed:
            q = q.where(Message.status != "failed")
        rows = (await s.execute(q)).scalars().all()
    return [StoredMessage(m.id, m.seq, m.role, m.content, m.account_id, m.status) for m in rows]


def to_history(msgs: list[StoredMessage]) -> list[HistoryItem]:
    return [HistoryItem(m.role, m.content) for m in msgs if m.content or m.role != "assistant"]  # type: ignore[arg-type]


async def append_message(
    conv_id: str,
    role: str,
    content: str,
    *,
    account_id: int | None = None,
    status: str = "complete",
    attachments: list | None = None,
    citations: list | None = None,
    attempts: list | None = None,
    hash_content: str | None = None,
) -> StoredMessage:
    async with session_scope() as s:
        last = (
            await s.execute(
                select(Message).where(Message.conversation_id == conv_id).order_by(Message.seq.desc()).limit(1)
            )
        ).scalar_one_or_none()
        last_ok = (
            await s.execute(
                select(Message.prefix_hash)
                .where(Message.conversation_id == conv_id, Message.status != "failed")
                .order_by(Message.seq.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        seq = (last.seq + 1) if last else 1
        m = Message(
            conversation_id=conv_id,
            seq=seq,
            role=role,
            content=content,
            account_id=account_id,
            status=status,
            attachments=attachments or [],
            citations=citations or [],
            attempts=attempts or [],
            prefix_hash=chain_hash(last_ok or GENESIS, role, hash_content if hash_content is not None else content),
        )
        s.add(m)
        conv = await s.get(Conversation, conv_id)
        if conv is not None:
            conv.updated_at = utcnow()
            if not conv.title and role == "user":
                conv.title = content.strip().splitlines()[0][:80] if content.strip() else ""
        await s.flush()
        return StoredMessage(m.id, m.seq, m.role, m.content, m.account_id, m.status)


async def set_message_status(msg_id: int, status: str, attempts: list | None = None) -> None:
    async with session_scope() as s:
        m = await s.get(Message, msg_id)
        if m is not None:
            m.status = status
            if attempts is not None:
                m.attempts = attempts


async def get_binding(conv_id: str, account_id: int) -> ConversationBinding | None:
    async with session_scope() as s:
        return (
            await s.execute(
                select(ConversationBinding).where(
                    ConversationBinding.conversation_id == conv_id, ConversationBinding.account_id == account_id
                )
            )
        ).scalar_one_or_none()


async def upsert_binding(conv_id: str, account_id: int, remote_ref: str, synced_seq: int) -> None:
    async with session_scope() as s:
        b = (
            await s.execute(
                select(ConversationBinding).where(
                    ConversationBinding.conversation_id == conv_id, ConversationBinding.account_id == account_id
                )
            )
        ).scalar_one_or_none()
        if b is None:
            b = ConversationBinding(conversation_id=conv_id, account_id=account_id)
            s.add(b)
        if remote_ref:
            b.remote_ref = remote_ref
        b.synced_seq, b.last_used_at = synced_seq, utcnow()


async def set_sticky(conv_id: str, account_id: int | None) -> None:
    async with session_scope() as s:
        c = await s.get(Conversation, conv_id)
        if c is not None:
            c.sticky_account_id = account_id


async def list_conversations(limit: int = 100) -> list[dict]:
    async with session_scope() as s:
        rows = (
            await s.execute(select(Conversation).order_by(Conversation.updated_at.desc()).limit(limit))
        ).scalars().all()
    return [
        {"id": c.id, "title": c.title, "model": c.model, "sticky_account_id": c.sticky_account_id,
         "updated_at": c.updated_at.isoformat() if c.updated_at else None}
        for c in rows
    ]
