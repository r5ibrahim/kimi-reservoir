"""Notifications: webhook (Slack/Discord/ntfy-compatible), optional desktop, and the events table."""

from __future__ import annotations

import asyncio
import logging
import time

import httpx

from .db import Event, session_scope

log = logging.getLogger(__name__)


class Notifier:
    def __init__(
        self,
        webhook_url: str = "",
        desktop: bool = False,
        throttle_s: float = 1800,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.webhook_url = webhook_url
        self.desktop = desktop
        self.throttle_s = throttle_s
        self._last: dict[str, float] = {}
        self._transport = transport
        self.sent: list[tuple[str, str]] = []  # for tests / dashboard

    async def record(self, kind: str, detail: str, account_id: int | None = None) -> None:
        try:
            async with session_scope() as s:
                s.add(Event(kind=kind, detail=detail[:2000], account_id=account_id))
        except Exception as exc:  # never let bookkeeping break serving
            log.debug("event write failed: %s", exc)

    async def notify(self, kind: str, message: str, *, key: str | None = None, account_id: int | None = None) -> bool:
        """Send an alert unless the same key fired within the throttle window."""
        key = key or f"{kind}:{account_id}"
        now = time.monotonic()
        if key in self._last and now - self._last[key] < self.throttle_s:
            return False
        self._last[key] = now
        self.sent.append((kind, message))
        log.warning("ALERT [%s] %s", kind, message)
        await self.record(f"alert:{kind}", message, account_id)
        await asyncio.gather(self._webhook(kind, message), self._desktop(kind, message), return_exceptions=True)
        return True

    async def _webhook(self, kind: str, message: str) -> None:
        if not self.webhook_url:
            return
        payload = {"text": f"[kimi-reservoir] {message}", "content": f"[kimi-reservoir] {message}", "kind": kind}
        try:
            async with httpx.AsyncClient(timeout=10, transport=self._transport) as c:
                if "ntfy" in self.webhook_url:
                    await c.post(self.webhook_url, content=message.encode(), headers={"Title": f"kimi-reservoir: {kind}"})
                else:
                    await c.post(self.webhook_url, json=payload)
        except httpx.HTTPError as exc:
            log.warning("webhook failed: %s", type(exc).__name__)

    async def _desktop(self, kind: str, message: str) -> None:
        if not self.desktop:
            return
        try:
            from desktop_notifier import DesktopNotifier  # optional extra

            await DesktopNotifier(app_name="kimi-reservoir").send(title=f"kimi-reservoir: {kind}", message=message)
        except Exception as exc:
            log.debug("desktop notification unavailable: %s", exc)
