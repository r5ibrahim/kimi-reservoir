"""Programmatic Alembic upgrade (used by the CLI and server startup)."""

from __future__ import annotations

import logging
from pathlib import Path


def _root() -> Path:
    return Path(__file__).resolve().parents[3]


def upgrade(revision: str = "head", url: str | None = None) -> None:
    from alembic import command
    from alembic.config import Config

    root = _root()
    ini = root / "alembic.ini"
    if not ini.exists():  # installed as a wheel without migrations: fall back to create_all
        raise FileNotFoundError(ini)
    cfg = Config(str(ini))
    cfg.set_main_option("script_location", str(root / "migrations"))
    if url:
        cfg.attributes["url"] = url
    logging.getLogger("alembic").setLevel(logging.WARNING)
    command.upgrade(cfg, revision)
