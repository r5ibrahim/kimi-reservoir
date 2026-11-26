"""Encrypted-at-rest storage for browser profiles.

A dormant account's Chromium profile exists only as  data/sessions/<label>.profile.enc
(tar.gz, AES-256-GCM, AAD bound to the label). Waking an account decrypts it into
data/runtime/<label>/ ; closing it re-seals and deletes the plaintext directory.
Caches are dropped before sealing to keep archives small.
"""

from __future__ import annotations

import asyncio
import io
import logging
import shutil
import tarfile
from pathlib import Path

from .crypto import Cipher

log = logging.getLogger(__name__)

# Chromium directories that are pure cache: never archived.
SKIP_DIRS = {
    "Cache",
    "Code Cache",
    "GPUCache",
    "ShaderCache",
    "GrShaderCache",
    "GraphiteDawnCache",
    "DawnCache",
    "DawnGraphiteCache",
    "DawnWebGPUCache",
    "CacheStorage",
    "ScriptCache",
    "Crashpad",
    "BrowserMetrics",
    "component_crx_cache",
    "optimization_guide_model_store",
    "Safe Browsing",
    "segmentation_platform",
}
SKIP_FILES = {"SingletonLock", "SingletonCookie", "SingletonSocket", "lockfile", "LOCK"}


def _aad(label: str) -> str:
    return f"reservoir:browser-profile:{label}"


class ProfileVault:
    def __init__(self, sessions_dir: Path, runtime_dir: Path, cipher: Cipher):
        self.sessions_dir = sessions_dir
        self.runtime_dir = runtime_dir
        self.cipher = cipher
        sessions_dir.mkdir(parents=True, exist_ok=True)
        runtime_dir.mkdir(parents=True, exist_ok=True)

    def archive_path(self, label: str) -> Path:
        return self.sessions_dir / f"{label}.profile.enc"

    def runtime_path(self, label: str) -> Path:
        return self.runtime_dir / label

    def has_session(self, label: str) -> bool:
        return self.archive_path(label).exists() or self.runtime_path(label).exists()

    # ---------------------------------------------------------------- sync helpers

    def _open_sync(self, label: str) -> Path:
        dest = self.runtime_path(label)
        if dest.exists() and any(dest.iterdir()):
            # Leftover plaintext from a crash is newer than the archive: reuse it.
            return dest
        dest.mkdir(parents=True, exist_ok=True)
        arc = self.archive_path(label)
        if arc.exists():
            raw = self.cipher.decrypt_file(arc, _aad(label))
            with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
                tf.extractall(dest, filter="data")
        return dest

    def _seal_sync(self, label: str) -> None:
        src = self.runtime_path(label)
        if not src.exists():
            return
        buf = io.BytesIO()

        def _filter(ti: tarfile.TarInfo) -> tarfile.TarInfo | None:
            parts = Path(ti.name).parts
            if any(p in SKIP_DIRS for p in parts) or (parts and parts[-1] in SKIP_FILES):
                return None
            if ti.issym() or ti.islnk():
                return None
            return ti

        with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=6) as tf:
            for child in sorted(src.iterdir()):
                tf.add(child, arcname=child.name, filter=_filter)
        self.cipher.encrypt_file(buf.getvalue(), self.archive_path(label), _aad(label))
        shutil.rmtree(src, ignore_errors=True)
        log.info("profile %s sealed (%d KiB)", label, len(buf.getvalue()) // 1024)

    # ---------------------------------------------------------------- async API

    async def open(self, label: str) -> Path:
        return await asyncio.to_thread(self._open_sync, label)

    async def seal(self, label: str) -> None:
        await asyncio.to_thread(self._seal_sync, label)

    async def seal_orphans(self, live_labels: set[str]) -> list[str]:
        """Seal plaintext profiles left behind by a crash (not currently live)."""
        sealed = []
        for d in self.runtime_dir.iterdir():
            if d.is_dir() and d.name not in live_labels:
                try:
                    await self.seal(d.name)
                    sealed.append(d.name)
                except Exception as exc:  # pragma: no cover
                    log.warning("could not seal orphan profile %s: %s", d.name, type(exc).__name__)
        return sealed

    def delete(self, label: str) -> None:
        self.archive_path(label).unlink(missing_ok=True)
        shutil.rmtree(self.runtime_path(label), ignore_errors=True)

    def export_bytes(self, label: str) -> bytes:
        """Encrypted archive, for moving a session laptop -> server (same master key)."""
        return self.archive_path(label).read_bytes()

    def import_bytes(self, label: str, blob: bytes) -> None:
        self.cipher.decrypt(blob, _aad(label))  # validates key + label binding
        self.archive_path(label).write_bytes(blob)
