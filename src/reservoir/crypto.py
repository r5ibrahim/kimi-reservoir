"""AES-256-GCM encryption for sessions at rest.

Key resolution order:
  1. RESERVOIR_MASTER_KEY (urlsafe base64, 32 bytes)
  2. RESERVOIR_MASTER_KEY_FILE (file containing the same)
  3. OS keychain (service "kimi-reservoir", user "master-key") via `keyring`

Blob format:  b"KRV1" | 12-byte nonce | ciphertext+tag.   The associated data binds
each blob to its purpose (e.g. "account:42:browser-profile") so blobs cannot be swapped
between accounts without detection.
"""

from __future__ import annotations

import base64
import os
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

MAGIC = b"KRV1"
KEYRING_SERVICE = "kimi-reservoir"
KEYRING_USER = "master-key"


class KeyUnavailableError(RuntimeError):
    pass


def generate_key() -> str:
    return base64.urlsafe_b64encode(AESGCM.generate_key(bit_length=256)).decode()


def _decode_key(raw: str) -> bytes:
    raw = raw.strip()
    key = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    if len(key) != 32:
        raise KeyUnavailableError("master key must decode to exactly 32 bytes")
    return key


def load_key(master_key: str = "", master_key_file: str = "") -> bytes:
    if master_key:
        return _decode_key(master_key)
    if master_key_file:
        return _decode_key(Path(master_key_file).read_text())
    try:
        import keyring

        stored = keyring.get_password(KEYRING_SERVICE, KEYRING_USER)
    except Exception as exc:  # no backend on headless servers
        raise KeyUnavailableError(
            "No RESERVOIR_MASTER_KEY set and OS keychain unavailable. Run `pool keygen`."
        ) from exc
    if not stored:
        raise KeyUnavailableError("No master key found. Run `pool keygen` first.")
    return _decode_key(stored)


def store_key_in_keychain(key_b64: str) -> None:
    import keyring

    keyring.set_password(KEYRING_SERVICE, KEYRING_USER, key_b64)


class Cipher:
    def __init__(self, key: bytes):
        self._aead = AESGCM(key)

    def encrypt(self, plaintext: bytes, aad: str) -> bytes:
        nonce = os.urandom(12)
        return MAGIC + nonce + self._aead.encrypt(nonce, plaintext, aad.encode())

    def decrypt(self, blob: bytes, aad: str) -> bytes:
        if not blob.startswith(MAGIC):
            raise ValueError("not a reservoir-encrypted blob")
        nonce, ct = blob[4:16], blob[16:]
        return self._aead.decrypt(nonce, ct, aad.encode())

    def encrypt_file(self, plaintext: bytes, dest: Path, aad: str) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        tmp.write_bytes(self.encrypt(plaintext, aad))
        os.replace(tmp, dest)

    def decrypt_file(self, src: Path, aad: str) -> bytes:
        return self.decrypt(src.read_bytes(), aad)


_cipher: Cipher | None = None


def get_cipher() -> Cipher:
    global _cipher
    if _cipher is None:
        from .settings import get_settings

        s = get_settings()
        _cipher = Cipher(load_key(s.master_key, s.master_key_file))
    return _cipher


def set_cipher(c: Cipher | None) -> None:
    """Test hook."""
    global _cipher
    _cipher = c
