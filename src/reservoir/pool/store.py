"""Encrypted per-account session blobs in the accounts table (Kimi Code tokens)."""

from __future__ import annotations

from sqlalchemy import select, update

from ..adapters.base import SessionStore
from ..crypto import Cipher
from ..db import Account, session_scope


def _aad(account_id: int) -> str:
    return f"reservoir:token:{account_id}"


class DbSessionStore(SessionStore):
    def __init__(self, cipher: Cipher):
        self.cipher = cipher

    async def save_blob(self, account_id: int, blob: bytes) -> None:
        enc = self.cipher.encrypt(blob, _aad(account_id))
        async with session_scope() as s:
            await s.execute(update(Account).where(Account.id == account_id).values(session_blob=enc))

    async def load_blob(self, account_id: int) -> bytes | None:
        async with session_scope() as s:
            enc = (await s.execute(select(Account.session_blob).where(Account.id == account_id))).scalar_one_or_none()
        if not enc:
            return None
        return self.cipher.decrypt(enc, _aad(account_id))
