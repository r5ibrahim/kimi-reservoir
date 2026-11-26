"""Kimi Code adapter: the official Kimi Code CLI `/login` device-authorization flow, per account.

Mirrors MoonshotAI/kimi-code `packages/oauth` (v2.8.x):
  * POST {oauth_host}/api/oauth/device_authorization   form: client_id
  * POST {oauth_host}/api/oauth/token                  form: client_id, device_code,
                                                         grant_type=urn:ietf:params:oauth:grant-type:device_code
      -> 200 {access_token, refresh_token, expires_in, scope, token_type}
      -> 400 {error: authorization_pending | slow_down | expired_token | access_denied}
  * refresh: POST {oauth_host}/api/oauth/token  form: client_id, grant_type=refresh_token, refresh_token
      -> 401/403/invalid_grant = re-login required; 429/5xx = retry with backoff
  * Device headers on every call: X-Msh-Platform/Version/Device-Name/Device-Model/Os-Version/Device-Id
  * Model calls: POST {base_url}/chat/completions (OpenAI-style, stream) with Authorization: Bearer
  * Quota: GET {base_url}/usages -> {usages: {limit_5h: {used_ratio, reset_time}, limit_7d: ...}}

Each account gets its own stable device id (like the CLI's ~/.kimi/device_id) so the
service sees one consistent device per account.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import mimetypes
import platform
import socket
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from .base import (
    AccountHandle,
    AdapterError,
    ConversationRef,
    Done,
    HealthResult,
    LimitsStatus,
    NeedsLogin,
    OutgoingMessage,
    PlanInactive,
    SessionAdapter,
    SessionStore,
    StreamEvent,
    TextDelta,
    UsageLimited,
)

log = logging.getLogger(__name__)

DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"
REFRESH_MARGIN_S = 300
RETRYABLE = {429, 500, 502, 503, 504}

#: Callback the CLI passes to show the device page to the human: (url, user_code, expires_in)
DevicePrompt = Callable[[str, str, int | None], Awaitable[None] | None]


@dataclass
class KimiCodeConfig:
    oauth_host: str = "https://auth.kimi.com"
    base_url: str = "https://api.kimi.com/coding/v1"
    client_id: str = "17e5f671-d194-4dfb-9706-5516cb48c098"
    cli_version: str = "2.8.0"
    product_name: str = "kimi-code-cli"
    platform: str = "kimi_code_cli"
    model: str = "kimi-for-coding"
    request_timeout_s: float = 30.0
    stream_idle_timeout_s: float = 120.0
    login_timeout_s: float = 900.0


@dataclass
class TokenInfo:
    access_token: str
    refresh_token: str
    expires_at: float
    scope: str = ""
    token_type: str = "Bearer"

    @classmethod
    def from_response(cls, data: dict[str, Any]) -> TokenInfo:
        at, rt = data.get("access_token"), data.get("refresh_token")
        try:
            expires_in = float(data.get("expires_in", 0))
        except (TypeError, ValueError):
            expires_in = 0
        if not at or not rt or expires_in <= 0:
            raise AdapterError("OAuth response missing access_token/refresh_token/expires_in")
        return cls(at, rt, time.time() + expires_in, str(data.get("scope", "")), str(data.get("token_type", "Bearer")))

    def to_json(self) -> bytes:
        return json.dumps(self.__dict__).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> TokenInfo:
        return cls(**json.loads(raw))


def _ascii(v: str, fallback: str = "unknown") -> str:
    cleaned = "".join(ch for ch in v if 0x20 <= ord(ch) <= 0x7E).strip()
    return cleaned or fallback


def _device_model() -> str:
    system, release, machine = platform.system(), platform.release(), platform.machine()
    if system == "Darwin":
        return f"macOS {platform.mac_ver()[0] or release} {machine}"
    if system == "Windows":
        return f"Windows {platform.version()} {machine}"
    return f"{system} {release} {machine}".strip()


def _iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _error_detail(data: dict[str, Any]) -> str:
    for k in ("error_description", "message", "error"):
        v = data.get(k)
        if isinstance(v, str) and v:
            return v
        if isinstance(v, dict) and isinstance(v.get("message"), str):
            return v["message"]
    return "unknown"


class KimiCodeAdapter(SessionAdapter):
    kind = "kimi_code"
    models = ("kimi-for-coding", "kimi-code")

    def __init__(
        self,
        account: AccountHandle,
        store: SessionStore,
        config: KimiCodeConfig | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        super().__init__(account)
        self.store = store
        self.cfg = config or KimiCodeConfig()
        self._transport = transport
        self._sleep = sleep
        self._client: httpx.AsyncClient | None = None
        self._token: TokenInfo | None = None
        self._lock = asyncio.Lock()
        self.device_id = account.device_id or str(uuid.uuid4())

    # ------------------------------------------------------------------ plumbing

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                transport=self._transport,
                timeout=httpx.Timeout(self.cfg.request_timeout_s, read=self.cfg.stream_idle_timeout_s),
            )
        return self._client

    def device_headers(self) -> dict[str, str]:
        return {
            "User-Agent": f"{self.cfg.product_name}/{self.cfg.cli_version}",
            "X-Msh-Platform": self.cfg.platform,
            "X-Msh-Version": self.cfg.cli_version,
            "X-Msh-Device-Name": _ascii(socket.gethostname()),
            "X-Msh-Device-Model": _ascii(_device_model()),
            "X-Msh-Os-Version": _ascii(platform.release()),
            "X-Msh-Device-Id": self.device_id,
        }

    async def _post_form(self, path: str, form: dict[str, str]) -> tuple[int, dict[str, Any]]:
        url = f"{self.cfg.oauth_host.rstrip('/')}{path}"
        try:
            r = await self.client.post(
                url,
                data=form,
                headers={**self.device_headers(), "Accept": "application/json"},
            )
        except httpx.HTTPError as exc:
            raise AdapterError(f"OAuth request failed: {type(exc).__name__}") from exc
        try:
            data = r.json()
        except ValueError:
            data = {}
        return r.status_code, data if isinstance(data, dict) else {}

    async def _load_token(self) -> TokenInfo | None:
        if self._token is None:
            raw = await self.store.load_blob(self.account.id)
            if raw:
                self._token = TokenInfo.from_json(raw)
        return self._token

    async def _save_token(self, tok: TokenInfo) -> None:
        self._token = tok
        await self.store.save_blob(self.account.id, tok.to_json())

    # ------------------------------------------------------------------ login

    async def login_interactive(self, on_prompt: DevicePrompt | None = None) -> None:
        status, data = await self._post_form("/api/oauth/device_authorization", {"client_id": self.cfg.client_id})
        if status != 200:
            raise AdapterError(f"Device authorization failed (HTTP {status}): {_error_detail(data)}")
        device_code = data.get("device_code")
        user_code = data.get("user_code")
        url = data.get("verification_uri_complete") or data.get("verification_uri")
        if not (device_code and user_code and url):
            raise AdapterError("Device authorization response incomplete")
        interval = float(data.get("interval") or 5)
        expires_in = int(data["expires_in"]) if data.get("expires_in") else None

        if on_prompt is not None:
            res = on_prompt(url, user_code, expires_in)
            if asyncio.iscoroutine(res):
                await res

        deadline = time.monotonic() + (expires_in or self.cfg.login_timeout_s)
        while time.monotonic() < deadline:
            await self._sleep(interval)
            status, data = await self._post_form(
                "/api/oauth/token",
                {"client_id": self.cfg.client_id, "device_code": device_code, "grant_type": DEVICE_GRANT},
            )
            if status == 200 and data.get("access_token"):
                await self._save_token(TokenInfo.from_response(data))
                return
            if status >= 500:
                continue  # transient; keep polling
            err = data.get("error", "")
            if err == "authorization_pending":
                continue
            if err == "slow_down":
                interval += 5
                continue
            if err == "expired_token":
                raise NeedsLogin("device code expired before authorization")
            if err == "access_denied":
                raise NeedsLogin("authorization denied")
            raise AdapterError(f"Device token polling failed (HTTP {status}): {_error_detail(data)}")
        raise NeedsLogin("device authorization timed out")

    # ------------------------------------------------------------------ tokens

    async def _refresh(self, tok: TokenInfo) -> TokenInfo:
        last: Exception | None = None
        for attempt in range(3):
            try:
                status, data = await self._post_form(
                    "/api/oauth/token",
                    {"client_id": self.cfg.client_id, "grant_type": "refresh_token", "refresh_token": tok.refresh_token},
                )
            except AdapterError as exc:
                last = exc
                await self._sleep(2**attempt)
                continue
            if status == 200 and data.get("access_token"):
                new = TokenInfo.from_response(data)
                await self._save_token(new)
                log.info("account %s: token refreshed", self.account.label)
                return new
            if status in (401, 403) or data.get("error") == "invalid_grant":
                raise NeedsLogin(f"token refresh rejected: {_error_detail(data)}")
            if status in RETRYABLE:
                last = AdapterError(f"token refresh HTTP {status}")
                await self._sleep(2**attempt)
                continue
            raise AdapterError(f"token refresh failed (HTTP {status}): {_error_detail(data)}")
        raise last or AdapterError("token refresh failed after retries")

    async def access_token(self, force_refresh: bool = False) -> str:
        async with self._lock:
            tok = await self._load_token()
            if tok is None or not tok.access_token:
                raise NeedsLogin("no token stored; run login")
            if force_refresh or tok.expires_at - time.time() < REFRESH_MARGIN_S:
                tok = await self._refresh(tok)
            return tok.access_token

    async def start(self) -> None:
        await self.access_token()

    # ------------------------------------------------------------------ limits / health

    async def get_limits_status(self) -> LimitsStatus:
        token = await self.access_token()
        r = await self._get_usages(token)
        if r.status_code == 401:
            token = await self.access_token(force_refresh=True)
            r = await self._get_usages(token)
            if r.status_code == 401:
                raise NeedsLogin("usage endpoint rejected token after refresh")
        if r.status_code == 404:
            return LimitsStatus(detail={"note": "usage endpoint not available"})
        if r.status_code >= 400:
            raise AdapterError(f"usages HTTP {r.status_code}")
        payload = r.json() if r.content else {}
        usages = payload.get("usages", {}) if isinstance(payload, dict) else {}
        worst_ratio, reset_at, detail = 0.0, None, {}
        for key in ("limit_5h", "limit_7d", "limit_month_total", "limit_month_code"):
            entry = usages.get(key)
            if not isinstance(entry, dict):
                continue
            try:
                used = float(entry.get("used_ratio"))
            except (TypeError, ValueError):
                continue
            rt = _iso(entry.get("reset_time"))
            detail[key] = {"used_ratio": used, "reset_time": rt.isoformat() if rt else None}
            if used >= worst_ratio:
                worst_ratio = used
                if used >= 1.0:
                    reset_at = max(reset_at, rt) if (reset_at and rt) else (rt or reset_at)
        limited = worst_ratio >= 1.0
        return LimitsStatus(limited=limited, reset_at=reset_at, remaining_ratio=max(0.0, 1 - worst_ratio), detail=detail)

    async def _get_usages(self, token: str) -> httpx.Response:
        try:
            return await self.client.get(
                f"{self.cfg.base_url.rstrip('/')}/usages",
                headers={**self.device_headers(), "Authorization": f"Bearer {token}", "Accept": "application/json"},
            )
        except httpx.HTTPError as exc:
            raise AdapterError(f"usages request failed: {type(exc).__name__}") from exc

    async def check_health(self) -> HealthResult:
        try:
            lim = await self.get_limits_status()
        except NeedsLogin as exc:
            return HealthResult(False, "needs_login", str(exc))
        except AdapterError as exc:
            return HealthResult(False, "error", str(exc))
        if lim.limited:
            return HealthResult(True, "usage_limited", "quota exhausted", lim.reset_at)
        return HealthResult(True, "ok")

    # ------------------------------------------------------------------ send

    def _build_messages(self, conv: ConversationRef, msg: OutgoingMessage) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = [{"role": h.role, "content": h.content} for h in conv.history]
        text = msg.text
        if conv.preamble:
            text = f"{conv.preamble}\n\n{text}"
        parts: list[dict[str, Any]] = []
        for att in msg.attachments:
            if att.path is None:
                continue
            mime = att.mime or mimetypes.guess_type(att.name)[0] or "application/octet-stream"
            data = att.path.read_bytes()
            if mime.startswith("image/"):
                b64 = base64.b64encode(data).decode()
                parts.append({"type": "image_url", "image_url": {"url": f"data:{mime};base64,{b64}"}})
            else:
                body = data.decode("utf-8", errors="replace")
                text += f"\n\n--- file: {att.name} ---\n{body}\n--- end of {att.name} ---"
        if parts:
            out.append({"role": "user", "content": [{"type": "text", "text": text}, *parts]})
        else:
            out.append({"role": "user", "content": text})
        return out

    async def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        body: dict[str, Any] = {
            "model": self.cfg.model,
            "messages": self._build_messages(conversation, message),
            "stream": True,
        }
        for k in ("temperature", "top_p", "max_tokens", "prompt_cache_key"):
            if k in conversation.options:
                body[k] = conversation.options[k]
        body.setdefault("prompt_cache_key", conversation.conversation_id)

        token = await self.access_token()
        url = f"{self.cfg.base_url.rstrip('/')}/chat/completions"
        for attempt in range(2):
            headers = {
                **self.device_headers(),
                "Authorization": f"Bearer {token}",
                "Accept": "text/event-stream",
                "Content-Type": "application/json",
            }
            try:
                async with self.client.stream("POST", url, json=body, headers=headers) as r:
                    if r.status_code == 401 and attempt == 0:
                        await r.aread()
                        token = await self.access_token(force_refresh=True)
                        continue
                    if r.status_code >= 400:
                        raw = await r.aread()
                        await self._raise_for_status(r.status_code, raw)
                    full: list[str] = []
                    usage: dict[str, Any] = {}
                    async for line in r.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            break
                        try:
                            chunk = json.loads(data)
                        except ValueError:
                            continue
                        if isinstance(chunk.get("error"), dict):
                            raise AdapterError(f"stream error: {_error_detail(chunk)}")
                        if chunk.get("usage"):
                            usage = chunk["usage"]
                        for ch in chunk.get("choices") or []:
                            piece = (ch.get("delta") or {}).get("content")
                            if piece:
                                full.append(piece)
                                yield TextDelta(piece)
                    yield Done("".join(full), usage=usage)
                    return
            except httpx.HTTPError as exc:
                raise AdapterError(f"chat request failed: {type(exc).__name__}") from exc
        raise NeedsLogin("chat endpoint rejected token after refresh")

    async def _raise_for_status(self, status: int, raw: bytes) -> None:
        try:
            data = json.loads(raw) if raw else {}
        except ValueError:
            data = {}
        detail = _error_detail(data) if isinstance(data, dict) else "unknown"
        if status == 401:
            raise NeedsLogin(f"unauthorized: {detail}")
        if status == 402:
            raise PlanInactive(f"payment required: {detail}")
        if status == 403:
            raise NeedsLogin(f"forbidden: {detail}")
        if status == 429:
            reset_at = None
            try:
                lim = await self.get_limits_status()
                reset_at = lim.reset_at
            except AdapterError:
                pass
            raise UsageLimited(f"rate limited: {detail}", reset_at=reset_at or None)
        raise AdapterError(f"HTTP {status}: {detail}")

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None


def default_cooldown_reset(now: datetime, seconds: int) -> datetime:
    return now + timedelta(seconds=seconds)
