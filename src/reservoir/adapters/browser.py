"""Browser session adapter for kimi.com chat (Playwright, one persistent profile per account).

No stealth, no fingerprint changes, no challenge solving: a stock Chromium driven like a
person would use it. Anything that looks like a login wall or verification step raises
NeedsLogin so the pool takes the account out of rotation and asks you to log in by hand.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from .base import (
    AccountHandle,
    AdapterError,
    Attachment,
    Citation,
    ConversationRef,
    Done,
    HealthResult,
    LimitsStatus,
    NeedsLogin,
    OutgoingMessage,
    RemoteRef,
    SessionAdapter,
    Stalled,
    StreamEvent,
    TextDelta,
    UsageLimited,
)
from .selectors import Resolver, SelectorConfig, parse_reset_time

log = logging.getLogger(__name__)

FILE_EXT_RE = re.compile(r"\.(pdf|docx?|xlsx?|pptx?|csv|zip|png|jpe?g|gif|webp|svg|txt|md|json|py|html?)(\?|$)", re.I)


class PageState(StrEnum):
    LOGGED_IN = "logged_in"
    LOGGED_OUT = "logged_out"
    CHALLENGE = "challenge"
    UNKNOWN = "unknown"


class BrowserRuntime:
    """One Playwright driver per process, shared by every browser adapter."""

    def __init__(self) -> None:
        self._pw: Any = None
        self._cm: Any = None
        self._lock = asyncio.Lock()

    async def get(self) -> Any:
        async with self._lock:
            if self._pw is None:
                from playwright.async_api import async_playwright

                self._cm = async_playwright()
                self._pw = await self._cm.start()
            return self._pw

    async def stop(self) -> None:
        async with self._lock:
            if self._cm is not None:
                await self._cm.__aexit__(None, None, None)
            self._pw, self._cm = None, None


@dataclass
class BrowserOptions:
    headless: bool = True
    channel: str = ""
    base_url: str = ""  # overrides selectors.site.base_url / new_chat_url when set
    login_timeout_s: float = 900
    viewport: tuple[int, int] = (1280, 900)


class BrowserAdapter(SessionAdapter):
    kind = "browser"
    models = ("kimi", "kimi-search")

    def __init__(
        self,
        account: AccountHandle,
        vault: Any,  # ProfileVault
        selectors: SelectorConfig,
        runtime: BrowserRuntime,
        options: BrowserOptions | None = None,
    ):
        super().__init__(account)
        self.vault = vault
        self.cfg = selectors
        self.runtime = runtime
        self.opts = options or BrowserOptions()
        self._context: Any = None
        self._page: Any = None
        self._busy = asyncio.Lock()

    # ------------------------------------------------------------------ helpers

    @property
    def base_url(self) -> str:
        return self.opts.base_url or self.cfg.site.get("base_url", "https://www.kimi.com/")

    @property
    def new_chat_url(self) -> str:
        return self.opts.base_url or self.cfg.site.get("new_chat_url") or self.base_url

    @property
    def is_open(self) -> bool:
        return self._context is not None

    def _reload_selectors(self) -> None:
        self.cfg = self.cfg.maybe_reload()

    async def _launch(self, headless: bool) -> None:
        pw = await self.runtime.get()
        profile = await self.vault.open(self.account.label)
        kwargs: dict[str, Any] = {
            "headless": headless,
            "viewport": {"width": self.opts.viewport[0], "height": self.opts.viewport[1]},
            "accept_downloads": True,
        }
        if self.opts.channel:
            kwargs["channel"] = self.opts.channel
        self._context = await pw.chromium.launch_persistent_context(str(profile), **kwargs)
        self._context.set_default_timeout(self.cfg.t("navigation_timeout_s", 45) * 1000)
        self._page = self._context.pages[0] if self._context.pages else await self._context.new_page()

    async def _goto(self, url: str) -> None:
        await self._page.goto(url, wait_until="domcontentloaded")
        # let the SPA hydrate: wait for either the composer or a login button
        r = Resolver(self._page, self.cfg)
        deadline = time.monotonic() + self.cfg.t("composer_timeout_s", 20)
        while time.monotonic() < deadline:
            if await r.exists("composer") or await r.exists("login_button"):
                return
            await asyncio.sleep(0.3)

    async def detect_state(self, page: Any | None = None) -> PageState:
        page = page or self._page
        r = Resolver(page, self.cfg)
        login_pat = self.cfg.site.get("login_url_pattern")
        if login_pat and re.search(login_pat, page.url or ""):
            return PageState.LOGGED_OUT
        if await r.exists("challenge_frame"):
            return PageState.CHALLENGE
        notices = await r.region_texts()
        title = ""
        try:
            title = await page.title()
        except Exception:
            pass
        if self.cfg.matches("challenge", notices + "\n" + title):
            return PageState.CHALLENGE
        if await r.exists("login_button"):
            return PageState.LOGGED_OUT
        if await r.exists("composer") or await r.exists("logged_in_marker"):
            return PageState.LOGGED_IN
        # No composer at all: look at the whole page for a verification wall.
        try:
            body = await page.evaluate("() => (document.body && document.body.innerText || '').slice(0, 4000)")
        except Exception:
            body = ""
        if self.cfg.matches("challenge", body):
            return PageState.CHALLENGE
        return PageState.UNKNOWN

    def _raise_for_state(self, state: PageState) -> None:
        if state == PageState.LOGGED_OUT:
            raise NeedsLogin("kimi.com shows a login prompt (session logged out)")
        if state == PageState.CHALLENGE:
            raise NeedsLogin("kimi.com shows a verification/challenge page; log in by hand")

    # ------------------------------------------------------------------ lifecycle

    async def login_interactive(
        self,
        done_signal: Callable[[], Awaitable[bool]] | None = None,
        on_status: Callable[[str], None] | None = None,
    ) -> None:
        """Open a HEADED window on this account's profile; you log in yourself.

        Completes when the page shows a logged-in state twice in a row (or `done_signal()`
        returns True, e.g. you pressed Enter in the CLI and the page is logged in).
        """
        await self.close()
        await self._launch(headless=False)
        try:
            await self._goto(self.base_url)
            if on_status:
                on_status("Window open: log in to kimi.com in it. This tool never sees your password.")
            deadline = time.monotonic() + self.opts.login_timeout_s
            streak = 0
            while time.monotonic() < deadline:
                state = await self.detect_state()
                streak = streak + 1 if state == PageState.LOGGED_IN else 0
                if streak >= 2:
                    return
                if done_signal is not None and await done_signal():
                    if state == PageState.LOGGED_IN:
                        return
                    if on_status:
                        on_status(f"Page does not look logged in yet (state={state}). Keep going.")
                await asyncio.sleep(2)
            raise NeedsLogin("login window timed out before a logged-in page was detected")
        finally:
            await self.close()

    async def start(self) -> None:
        if self.is_open:
            return
        await self._launch(headless=self.opts.headless)
        try:
            await self._goto(self.base_url)
            self._raise_for_state(await self.detect_state())
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        ctx, self._context, self._page = self._context, None, None
        if ctx is not None:
            try:
                await ctx.close()
            except Exception:
                pass
            await self.vault.seal(self.account.label)

    async def check_health(self) -> HealthResult:
        was_open = self.is_open
        try:
            if not was_open:
                await self._launch(headless=True)
                await self._goto(self.base_url)
            if self._busy.locked():
                return HealthResult(True, "ok", "busy (serving a turn)")
            state = await self.detect_state()
            if state in (PageState.LOGGED_OUT, PageState.CHALLENGE):
                return HealthResult(False, "needs_login", f"page state: {state}")
            notices = await Resolver(self._page, self.cfg).region_texts()
            if self.cfg.matches("usage_limit", notices):
                return HealthResult(True, "usage_limited", notices[:200], parse_reset_time(notices, self.cfg))
            if state == PageState.UNKNOWN:
                return HealthResult(False, "error", "could not recognise the page (selectors outdated?)")
            return HealthResult(True, "ok")
        except AdapterError as exc:
            return HealthResult(False, "error", str(exc))
        except Exception as exc:
            return HealthResult(False, "error", f"{type(exc).__name__}: {str(exc)[:200]}")
        finally:
            if not was_open:
                await self.close()

    async def get_limits_status(self) -> LimitsStatus:
        if not self.is_open or self._busy.locked():
            return LimitsStatus()
        notices = await Resolver(self._page, self.cfg).region_texts()
        hit = self.cfg.matches("usage_limit", notices)
        if hit:
            return LimitsStatus(limited=True, reset_at=parse_reset_time(notices, self.cfg), detail={"notice": hit})
        return LimitsStatus()

    # ------------------------------------------------------------------ turn

    async def _last_text(self, r: Resolver) -> str:
        loc = await r.find("assistant_text") or await r.find("assistant_message")
        if loc is None:
            return ""
        try:
            return (await loc.inner_text(timeout=2000)).strip()
        except Exception:
            return ""

    async def _set_web_search(self, r: Resolver, on: bool) -> bool:
        """Set the site's web-search toggle. Returns False if the page has no such toggle."""
        toggle = await r.find("web_search_toggle")
        if toggle is None:
            return False
        state = await toggle.evaluate(
            """el => {
                const a = el.getAttribute('aria-checked') ?? el.getAttribute('aria-pressed') ?? el.getAttribute('data-state');
                if (a !== null) return a === 'true' || a === 'checked' || a === 'on';
                return /\\b(active|checked|selected|on)\\b/.test(el.className || '');
            }"""
        )
        if bool(state) != on:
            await toggle.click()
            await asyncio.sleep(0.3)
        return True

    async def _upload(self, r: Resolver, files: list[Attachment]) -> None:
        paths = [str(a.path) for a in files if a.path is not None]
        if not paths:
            return
        inp = await r.find("file_input", visible=False)
        if inp is None:
            raise AdapterError("file upload input not found (selectors.yaml: file_input)")
        await inp.set_input_files(paths)
        await r.wait_for("upload_pending", 2.0)
        deadline = time.monotonic() + self.cfg.t("upload_timeout_s", 120)
        while await r.exists("upload_pending"):
            if time.monotonic() > deadline:
                raise AdapterError("file upload did not finish in time")
            await asyncio.sleep(0.5)

    async def _type_and_send(self, r: Resolver, text: str) -> None:
        composer = await r.wait_for("composer", self.cfg.t("composer_timeout_s", 20))
        if composer is None:
            self._raise_for_state(await self.detect_state())
            raise AdapterError("chat composer not found (selectors.yaml: composer)")
        await composer.click()
        await self._page.keyboard.press("ControlOrMeta+a")
        await self._page.keyboard.press("Delete")
        await self._page.keyboard.insert_text(text)
        await asyncio.sleep(0.2)
        btn = await r.find("send_button")
        if btn is not None and await btn.is_enabled():
            await btn.click()
        elif self.cfg.site.get("send_with_enter", True):
            await composer.press("Enter")
        else:
            raise AdapterError("send button not found (selectors.yaml: send_button)")

    async def _extract_links(self, r: Resolver) -> tuple[list[Citation], list[Attachment]]:
        msg = await r.find("assistant_message")
        if msg is None:
            return [], []
        try:
            links = await msg.locator("a[href]").evaluate_all(
                "els => els.map(a => ({href: a.href, text: (a.innerText||a.title||'').trim(), dl: a.hasAttribute('download')}))"
            )
        except Exception:
            return [], []
        cites, files, seen = [], [], set()
        for a in links:
            href = a.get("href", "")
            if not href.startswith("http") or href in seen:
                continue
            seen.add(href)
            if a.get("dl") or FILE_EXT_RE.search(href):
                files.append(Attachment(name=a.get("text") or href.rsplit("/", 1)[-1], url=href))
            else:
                cites.append(Citation(url=href, title=a.get("text", "")))
        return cites, files

    async def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        async with self._busy:
            self._reload_selectors()
            if not self.is_open:
                await self.start()
            page = self._page
            r = Resolver(page, self.cfg)
            T = self.cfg.t

            # 1. open the right chat
            target = conversation.remote_ref or self.new_chat_url
            if conversation.remote_ref:
                if page.url.rstrip("/") != conversation.remote_ref.rstrip("/"):
                    await self._goto(conversation.remote_ref)
            else:
                btn = await r.find("new_chat_button")
                if btn is not None and page.url.rstrip("/") != self.new_chat_url.rstrip("/"):
                    await btn.click()
                    await asyncio.sleep(0.5)
                else:
                    await self._goto(target)
            self._raise_for_state(await self.detect_state())

            notices = await r.region_texts()
            if self.cfg.matches("usage_limit", notices):
                raise UsageLimited(notices[:200], parse_reset_time(notices, self.cfg))

            # 2. options + attachments
            search_hint = ""
            if message.web_search is not None:
                has_toggle = await self._set_web_search(r, message.web_search)
                if not has_toggle and message.web_search:
                    search_hint = self.cfg.site.get("web_search_hint", "")
                    if not search_hint:
                        log.warning("account %s: no web search toggle and no web_search_hint", self.account.label)
            if message.attachments:
                await self._upload(r, message.attachments)

            # 3. type + send
            before_count = await r.count("assistant_message")
            before_text = await self._last_text(r) if before_count else ""
            text = search_hint + message.text
            if conversation.preamble:
                text = f"{conversation.preamble}\n\n{text}"
            await self._type_and_send(r, text)

            # 4. stream
            start = last_change = time.monotonic()
            emitted, last_text = "", ""
            seen_new = stop_seen = False
            diverged = False
            poll = T("poll_ms", 300) / 1000
            holdback = int(T("holdback_chars", 24))
            while True:
                now = time.monotonic()
                if now - start > T("max_turn_s", 900):
                    raise Stalled("turn exceeded max_turn_s")
                notices = await r.region_texts()
                if self.cfg.matches("challenge", notices):
                    raise NeedsLogin("verification prompt appeared mid-turn")
                if self.cfg.matches("usage_limit", notices):
                    raise UsageLimited(notices[:200], parse_reset_time(notices, self.cfg))

                if not seen_new:
                    count = await r.count("assistant_message")
                    cur = await self._last_text(r) if count else ""
                    if count > before_count or (count and cur and cur != before_text):
                        seen_new = True
                        last_change = now
                    else:
                        err = self.cfg.matches("error", notices)
                        if err:
                            raise AdapterError(f"site error: {err}")
                        if now - start > T("first_token_timeout_s", 90):
                            self._raise_for_state(await self.detect_state())
                            raise Stalled("no response started before first_token_timeout_s")
                        await asyncio.sleep(poll)
                        continue

                cur = await self._last_text(r)
                generating = await r.exists("stop_button")
                stop_seen = stop_seen or generating
                if cur != last_text:
                    last_text, last_change = cur, now

                if not emitted and cur and len(cur) < 400 and self.cfg.matches("usage_limit", cur):
                    raise UsageLimited(cur[:200], parse_reset_time(cur, self.cfg))

                # emit prefix-stable deltas
                if not diverged and cur:
                    if cur.startswith(emitted):
                        stable = cur[: max(len(emitted), len(cur) - holdback)] if generating else cur
                        if len(stable) > len(emitted):
                            yield TextDelta(stable[len(emitted):])
                            emitted = stable
                    else:
                        diverged = True  # markdown re-render rewrote earlier text; final text wins

                quiet = now - last_change
                if not generating and cur:
                    marker = stop_seen or await r.exists("done_marker")
                    if quiet * 1000 >= (T("settle_ms", 2000) if marker else T("settle_without_marker_ms", 6000)):
                        break
                if quiet > T("stall_timeout_s", 60):
                    raise Stalled("response stopped changing (stall_timeout_s)")
                err = self.cfg.matches("error", notices)
                if err and not generating:
                    raise AdapterError(f"site error: {err}")
                await asyncio.sleep(poll)

            final = last_text
            if not diverged and final.startswith(emitted) and len(final) > len(emitted):
                yield TextDelta(final[len(emitted):])

            pat = self.cfg.site.get("chat_url_pattern")
            if pat and re.search(pat, page.url or ""):
                yield RemoteRef(page.url)
            cites, files = await self._extract_links(r)
            yield Done(final, citations=cites, files=files, usage={"diverged_stream": diverged})
