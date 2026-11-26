"""Loads config/selectors.yaml and resolves its locator candidates against a Playwright page."""

from __future__ import annotations

import asyncio
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

CANDIDATE_KINDS = ("role", "text", "label", "placeholder", "testid", "css")


@dataclass
class SelectorConfig:
    site: dict[str, Any]
    locators: dict[str, list[dict[str, Any]]]
    texts: dict[str, list[str]]
    timing: dict[str, float]
    source: Path | None = None
    mtime: float = 0.0
    _compiled: dict[str, list[re.Pattern[str]]] = field(default_factory=dict, repr=False)

    @classmethod
    def load(cls, path: Path) -> SelectorConfig:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        cfg = cls(
            site=raw.get("site", {}),
            locators=raw.get("locators", {}),
            texts=raw.get("texts", {}),
            timing=raw.get("timing", {}),
            source=path,
            mtime=path.stat().st_mtime,
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        for key, cands in self.locators.items():
            if not isinstance(cands, list) or not cands:
                raise ValueError(f"selectors: locator '{key}' must be a non-empty list")
            for c in cands:
                kinds = [k for k in CANDIDATE_KINDS if k in c]
                if len(kinds) != 1:
                    raise ValueError(f"selectors: candidate {c!r} in '{key}' needs exactly one of {CANDIDATE_KINDS}")
                if "within" in c and c["within"] not in self.locators:
                    raise ValueError(f"selectors: '{key}' within unknown key '{c['within']}'")
                for field_name in ("name", "text", "label", "placeholder"):
                    pat = c.get(field_name)
                    if isinstance(pat, str) and "(?" in pat[1:] and re.search(r"\(\?[aiLmsux]+\)", pat[1:]):
                        raise ValueError(
                            f"selectors: '{key}' {field_name} {pat!r}: inline flags like (?i) are only "
                            "allowed at the very start (Playwright evaluates these regexes in JavaScript)"
                        )
                    if isinstance(pat, str):
                        _rx(pat)
        for pats in self.texts.values():
            for p in pats:
                re.compile(p)

    def maybe_reload(self) -> SelectorConfig:
        if self.source and self.source.exists() and self.source.stat().st_mtime != self.mtime:
            return SelectorConfig.load(self.source)
        return self

    def t(self, key: str, default: float) -> float:
        return float(self.timing.get(key, default))

    def patterns(self, key: str) -> list[re.Pattern[str]]:
        if key not in self._compiled:
            self._compiled[key] = [re.compile(p) for p in self.texts.get(key, [])]
        return self._compiled[key]

    def matches(self, key: str, text: str) -> str | None:
        for p in self.patterns(key):
            m = p.search(text)
            if m:
                return m.group(0)
        return None


def _rx(pattern: str) -> re.Pattern[str]:
    """Compile for Playwright, which re-creates the regex in JavaScript.

    JS has no inline flags, so a leading "(?i)" (or "(?is)" etc.) becomes compile flags.
    """
    flags = 0
    m = re.match(r"^\(\?([aiLmsux]+)\)", pattern)
    if m:
        for ch in m.group(1):
            flags |= {"i": re.I, "m": re.M, "s": re.S}.get(ch, 0)
        pattern = pattern[m.end():]
    return re.compile(pattern, flags)


def build_locator(scope: Any, cand: dict[str, Any]) -> Any:
    """Turn one candidate dict into a Playwright Locator on `scope` (Page or Locator)."""
    if "role" in cand:
        kwargs: dict[str, Any] = {}
        if "name" in cand:
            kwargs["name"] = _rx(cand["name"])
        loc = scope.get_by_role(cand["role"], **kwargs)
    elif "text" in cand:
        loc = scope.get_by_text(_rx(cand["text"]))
    elif "label" in cand:
        loc = scope.get_by_label(_rx(cand["label"]))
    elif "placeholder" in cand:
        loc = scope.get_by_placeholder(_rx(cand["placeholder"]))
    elif "testid" in cand:
        loc = scope.get_by_test_id(cand["testid"])
    else:
        loc = scope.locator(cand["css"])
    return loc


def _pick(loc: Any, nth: Any) -> Any:
    if nth in (None, "first"):
        return loc.first
    if nth == "last":
        return loc.last
    return loc.nth(int(nth))


class Resolver:
    """Resolves locator keys on a page, honoring candidate order, `within`, `nth` and visibility."""

    def __init__(self, page: Any, cfg: SelectorConfig):
        self.page = page
        self.cfg = cfg

    async def find(self, key: str, *, visible: bool = True) -> Any | None:
        for cand in self.cfg.locators.get(key, []):
            scope = self.page
            if "within" in cand:
                parent = await self.find(cand["within"], visible=visible)
                if parent is None:
                    continue
                scope = parent
            loc = build_locator(scope, cand)
            try:
                if await loc.count() == 0:
                    continue
                picked = _pick(loc, cand.get("nth"))
                if visible and not await picked.is_visible():
                    # try any visible match before giving up on this candidate
                    n = await loc.count()
                    order = range(n - 1, -1, -1) if cand.get("nth") == "last" else range(n)
                    for i in order:
                        if await loc.nth(i).is_visible():
                            return loc.nth(i)
                    continue
                return picked
            except Exception:
                continue
        return None

    async def wait_for(self, key: str, timeout_s: float, *, visible: bool = True, poll_s: float = 0.25) -> Any | None:
        deadline = time.monotonic() + timeout_s
        while True:
            loc = await self.find(key, visible=visible)
            if loc is not None or time.monotonic() >= deadline:
                return loc
            await asyncio.sleep(poll_s)

    async def exists(self, key: str) -> bool:
        return await self.find(key) is not None

    async def count(self, key: str) -> int:
        """Total matches of the first candidate that matches anything (for 'new message appeared')."""
        for cand in self.cfg.locators.get(key, []):
            if "within" in cand:
                continue
            try:
                n = await build_locator(self.page, cand).count()
            except Exception:
                continue
            if n:
                return n
        return 0

    async def region_texts(self, key: str = "notice_regions", limit: int = 20) -> str:
        chunks: list[str] = []
        for cand in self.cfg.locators.get(key, []):
            try:
                loc = build_locator(self.page, cand)
                n = min(await loc.count(), limit)
                for i in range(n):
                    el = loc.nth(i)
                    if await el.is_visible():
                        chunks.append(await el.inner_text(timeout=1000))
            except Exception:
                continue
        return "\n".join(chunks)


# --------------------------------------------------------------------------- reset time


def parse_reset_time(text: str, cfg: SelectorConfig, now: datetime | None = None) -> datetime | None:
    """Extract a reset time from a usage-limit message. `now` must be timezone-aware."""
    now = now or datetime.now().astimezone()
    for pat in cfg.patterns("reset_patterns"):
        for m in pat.finditer(text):
            g = {k: v for k, v in m.groupdict().items() if v}
            if "iso" in g:
                try:
                    dt = datetime.fromisoformat(g["iso"].replace("Z", "+00:00").replace(" ", "T"))
                    return dt if dt.tzinfo else dt.replace(tzinfo=now.tzinfo)
                except ValueError:
                    continue
            if "hh" in g and "mm" in g:
                hh, mm = int(g["hh"]), int(g["mm"])
                ampm = g.get("ampm", "").lower()
                if ampm == "pm" and hh < 12:
                    hh += 12
                if ampm == "am" and hh == 12:
                    hh = 0
                if hh > 23 or mm > 59:
                    continue
                cand = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
                if cand <= now:
                    cand += timedelta(days=1)
                return cand
            if "hours" in g or "minutes" in g:
                delta = timedelta(hours=int(g.get("hours", 0)), minutes=int(g.get("minutes", 0)))
                if delta.total_seconds() > 0:
                    return now + delta
    return None
