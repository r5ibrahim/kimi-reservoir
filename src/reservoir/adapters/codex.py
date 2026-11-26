"""Codex adapter: a ChatGPT (Plus/Pro) account signed in through the official Codex CLI login.

Mirrors openai/codex `codex-rs/login` + `codex-api` (CLI 0.17x):

Device-code login (default; works from the web UI and on servers):
  POST {issuer}/api/accounts/deviceauth/usercode   json {client_id}
       -> {device_auth_id, user_code, interval}
  user opens {issuer}/codex/device and enters the code
  POST {issuer}/api/accounts/deviceauth/token      json {device_auth_id, user_code}
       -> 403/404 while pending, 200 {authorization_code, code_verifier, code_challenge}
  POST {issuer}/oauth/token  form grant_type=authorization_code, code, client_id, code_verifier,
                                  redirect_uri={issuer}/deviceauth/callback
       -> {id_token, access_token, refresh_token}

Browser login (fallback, needs this machine's browser): PKCE with a one-shot callback server on
  http://127.0.0.1:1455/auth/callback, same token exchange.

Refresh: POST {issuer}/oauth/token json {client_id, grant_type: refresh_token, refresh_token}
  401 / invalid_grant / refresh_token_(expired|reused|invalidated) -> re-login required.

Model calls: POST https://chatgpt.com/backend-api/codex/responses (Responses API, SSE) with
  Authorization: Bearer, chatgpt-account-id, originator: codex_cli_rs, session-id.
Quota: x-codex-primary/secondary-used-percent and -reset-at response headers; 429 bodies carry
  {error: {type/code: usage_limit_reached, resets_at | resets_in_seconds}}.

Every account gets its OWN login (never the Codex CLI's ~/.codex/auth.json): refresh tokens
rotate, so sharing them would log the CLI out.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import mimetypes
import platform
import secrets
import time
import urllib.parse
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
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

LoginPrompt = Callable[[str, str | None, int | None], Awaitable[None] | None]
REFRESH_MARGIN_S = 300
PERMANENT_REFRESH_ERRORS = {"invalid_grant", "refresh_token_expired", "refresh_token_reused", "refresh_token_invalidated"}


@dataclass
class CodexConfig:
    issuer: str = "https://auth.openai.com"
    client_id: str = "app_EMoamEEZ73f0CkXaXp7hrann"
    base_url: str = "https://chatgpt.com/backend-api/codex"
    originator: str = "codex_cli_rs"
    client_version: str = "0.171.0"
    default_model: str = "gpt-6.2-sol"
    reasoning_effort: str = "low"
    callback_port: int = 1455
    login_timeout_s: float = 900
    request_timeout_s: float = 30
    stream_idle_timeout_s: float = 300


@dataclass
class CodexTokens:
    id_token: str
    access_token: str
    refresh_token: str
    account_id: str = ""
    email: str = ""
    plan: str = ""
    expires_at: float = 0.0
    last_refresh: float = field(default_factory=time.time)

    def to_json(self) -> bytes:
        return json.dumps(self.__dict__).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> CodexTokens:
        return cls(**json.loads(raw))

    @classmethod
    def from_response(cls, data: dict[str, Any], previous: CodexTokens | None = None) -> CodexTokens:
        id_token = data.get("id_token") or (previous.id_token if previous else "")
        access = data.get("access_token") or ""
        refresh = data.get("refresh_token") or (previous.refresh_token if previous else "")
        if not access or not refresh:
            raise AdapterError("token response missing access_token/refresh_token")
        claims = jwt_claims(id_token)
        auth = claims.get("https://api.openai.com/auth", {}) if isinstance(claims, dict) else {}
        exp = jwt_claims(access).get("exp")
        if not exp and data.get("expires_in"):
            exp = time.time() + float(data["expires_in"])
        return cls(
            id_token=id_token,
            access_token=access,
            refresh_token=refresh,
            account_id=str(auth.get("chatgpt_account_id") or (previous.account_id if previous else "")),
            email=str(claims.get("email") or (previous.email if previous else "")),
            plan=str(auth.get("chatgpt_plan_type") or (previous.plan if previous else "")),
            expires_at=float(exp or time.time() + 3600),
        )


def jwt_claims(token: str) -> dict[str, Any]:
    """Decode a JWT payload WITHOUT verifying it (only to read exp / account id the server gave us)."""
    try:
        payload = token.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except Exception:
        return {}


def pkce_pair() -> tuple[str, str]:
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(64)).rstrip(b"=").decode()
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return verifier, challenge


def _epoch(v: Any) -> datetime | None:
    try:
        return datetime.fromtimestamp(float(v), tz=UTC)
    except (TypeError, ValueError):
        return None


class CodexAdapter(SessionAdapter):
    kind = "codex"
    models = ("codex",)

    def __init__(
        self,
        account: AccountHandle,
        store: SessionStore,
        config: CodexConfig | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        super().__init__(account)
        self.store = store
        self.cfg = config or CodexConfig()
        self._transport = transport
        self._sleep = sleep
        self._client: httpx.AsyncClient | None = None
        self._tokens: CodexTokens | None = None
        self._lock = asyncio.Lock()
        self.last_limits: dict[str, Any] = {}

    # ------------------------------------------------------------------ plumbing

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                transport=self._transport,
                timeout=httpx.Timeout(self.cfg.request_timeout_s, read=self.cfg.stream_idle_timeout_s),
            )
        return self._client

    @property
    def user_agent(self) -> str:
        return f"{self.cfg.originator}/{self.cfg.client_version} ({platform.system()} {platform.release()}; {platform.machine()})"

    async def _load(self) -> CodexTokens | None:
        if self._tokens is None:
            raw = await self.store.load_blob(self.account.id)
            if raw:
                self._tokens = CodexTokens.from_json(raw)
        return self._tokens

    async def _save(self, t: CodexTokens) -> None:
        self._tokens = t
        await self.store.save_blob(self.account.id, t.to_json())

    async def _post(self, url: str, **kw: Any) -> tuple[int, dict[str, Any]]:
        try:
            r = await self.client.post(url, headers={"User-Agent": self.user_agent, "Accept": "application/json"}, **kw)
        except httpx.HTTPError as exc:
            raise AdapterError(f"auth request failed: {type(exc).__name__}") from exc
        try:
            data = r.json()
        except ValueError:
            data = {}
        return r.status_code, data if isinstance(data, dict) else {}

    async def _exchange_code(self, code: str, verifier: str, redirect_uri: str) -> CodexTokens:
        status, data = await self._post(
            f"{self.cfg.issuer}/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": redirect_uri,
                "client_id": self.cfg.client_id,
                "code_verifier": verifier,
            },
        )
        if status != 200:
            raise AdapterError(f"token exchange failed (HTTP {status}): {data.get('error', '')}")
        tokens = CodexTokens.from_response(data)
        await self._save(tokens)
        return tokens

    # ------------------------------------------------------------------ login

    async def login_interactive(self, on_prompt: LoginPrompt | None = None, method: str = "device") -> None:
        if method == "browser":
            await self._login_browser(on_prompt)
        else:
            await self._login_device(on_prompt)

    async def _prompt(self, on_prompt: LoginPrompt | None, url: str, code: str | None, expires: int | None) -> None:
        if on_prompt is not None:
            res = on_prompt(url, code, expires)
            if asyncio.iscoroutine(res):
                await res

    async def _login_device(self, on_prompt: LoginPrompt | None) -> None:
        api = f"{self.cfg.issuer}/api/accounts"
        status, data = await self._post(f"{api}/deviceauth/usercode", json={"client_id": self.cfg.client_id})
        if status == 404:
            raise AdapterError(
                "Device-code sign-in is not enabled for this ChatGPT account. Enable 'Device code "
                "authorization for Codex' in ChatGPT Settings > Security, or use the browser sign-in."
            )
        if status != 200:
            raise AdapterError(f"device code request failed (HTTP {status})")
        device_auth_id = data.get("device_auth_id")
        user_code = data.get("user_code") or data.get("usercode")
        if not device_auth_id or not user_code:
            raise AdapterError("device code response incomplete")
        try:
            interval = max(1.0, float(str(data.get("interval", "5")).strip()))
        except ValueError:
            interval = 5.0
        await self._prompt(on_prompt, f"{self.cfg.issuer}/codex/device", user_code, 900)

        deadline = time.monotonic() + min(900, self.cfg.login_timeout_s)
        while time.monotonic() < deadline:
            await self._sleep(interval)
            status, data = await self._post(
                f"{api}/deviceauth/token", json={"device_auth_id": device_auth_id, "user_code": user_code}
            )
            if status == 200 and data.get("authorization_code"):
                await self._exchange_code(
                    data["authorization_code"], data["code_verifier"], f"{self.cfg.issuer}/deviceauth/callback"
                )
                return
            if status in (403, 404):
                continue  # still waiting for you to approve
            raise AdapterError(f"device code polling failed (HTTP {status})")
        raise NeedsLogin("device code sign-in timed out (15 minutes)")

    async def _login_browser(self, on_prompt: LoginPrompt | None) -> None:
        verifier, challenge = pkce_pair()
        state = secrets.token_urlsafe(24)
        redirect_uri = f"http://127.0.0.1:{self.cfg.callback_port}/auth/callback"
        params = {
            "response_type": "code",
            "client_id": self.cfg.client_id,
            "redirect_uri": redirect_uri,
            "scope": "openid profile email offline_access",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": state,
            "id_token_add_organizations": "true",
            "codex_cli_simplified_flow": "true",
            "originator": self.cfg.originator,
        }
        url = f"{self.cfg.issuer}/oauth/authorize?{urllib.parse.urlencode(params)}"
        got: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                line = (await reader.readline()).decode(errors="replace")
                while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                    pass
                target = line.split(" ")[1] if " " in line else "/"
                q = urllib.parse.parse_qs(urllib.parse.urlparse(target).query)
                ok = target.startswith("/auth/callback") and q.get("state", [""])[0] == state and "code" in q
                body = (
                    "<h2>Signed in. You can close this tab and return to kimi-reservoir.</h2>"
                    if ok else "<h2>Sign-in failed or was cancelled.</h2>"
                ).encode()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: "
                             + str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n" + body)
                await writer.drain()
                if target.startswith("/auth/callback") and not got.done():
                    if ok:
                        got.set_result(q["code"][0])
                    else:
                        got.set_exception(NeedsLogin(q.get("error", ["sign-in failed"])[0]))
            finally:
                writer.close()

        try:
            server = await asyncio.start_server(handle, "127.0.0.1", self.cfg.callback_port)
        except OSError as exc:
            raise AdapterError(
                f"port {self.cfg.callback_port} is busy (is a Codex CLI login open?). Use device-code sign-in."
            ) from exc
        async with server:
            await self._prompt(on_prompt, url, None, int(self.cfg.login_timeout_s))
            try:
                code = await asyncio.wait_for(got, timeout=self.cfg.login_timeout_s)
            except TimeoutError:
                raise NeedsLogin("browser sign-in timed out") from None
        await self._exchange_code(code, verifier, redirect_uri)

    # ------------------------------------------------------------------ tokens

    async def _refresh(self, t: CodexTokens) -> CodexTokens:
        for attempt in range(3):
            status, data = await self._post(
                f"{self.cfg.issuer}/oauth/token",
                json={"client_id": self.cfg.client_id, "grant_type": "refresh_token", "refresh_token": t.refresh_token},
            )
            if status == 200 and data.get("access_token"):
                new = CodexTokens.from_response(data, previous=t)
                await self._save(new)
                log.info("account %s: ChatGPT token refreshed", self.account.label)
                return new
            err = data.get("error")
            code = err.get("code") if isinstance(err, dict) else err
            if status == 401 or code in PERMANENT_REFRESH_ERRORS:
                raise NeedsLogin(f"ChatGPT session expired ({code or status}); sign in again")
            if status in (429, 500, 502, 503, 504):
                await self._sleep(2**attempt)
                continue
            raise AdapterError(f"token refresh failed (HTTP {status})")
        raise AdapterError("token refresh failed after retries")

    async def tokens(self, force_refresh: bool = False) -> CodexTokens:
        async with self._lock:
            t = await self._load()
            if t is None or not t.access_token:
                raise NeedsLogin("not signed in; sign in with ChatGPT")
            stale = time.time() - t.last_refresh > 8 * 86400
            if force_refresh or stale or t.expires_at - time.time() < REFRESH_MARGIN_S:
                t = await self._refresh(t)
            return t

    def _headers(self, t: CodexTokens, session: str = "") -> dict[str, str]:
        h = {
            "Authorization": f"Bearer {t.access_token}",
            "originator": self.cfg.originator,
            "User-Agent": self.user_agent,
        }
        if t.account_id:
            h["chatgpt-account-id"] = t.account_id
        if session:
            h["session-id"] = session
        return h

    async def start(self) -> None:
        await self.tokens()

    # ------------------------------------------------------------------ health / limits

    async def list_models(self) -> list[str]:
        t = await self.tokens()
        r = await self.client.get(
            f"{self.cfg.base_url}/models", params={"client_version": self.cfg.client_version}, headers=self._headers(t)
        )
        if r.status_code == 401:
            t = await self.tokens(force_refresh=True)
            r = await self.client.get(
                f"{self.cfg.base_url}/models", params={"client_version": self.cfg.client_version},
                headers=self._headers(t),
            )
            if r.status_code == 401:
                raise NeedsLogin("ChatGPT rejected the session")
        if r.status_code >= 400:
            raise AdapterError(f"models HTTP {r.status_code}")
        data = r.json()
        items = data.get("models", data.get("data", [])) if isinstance(data, dict) else data
        return [m.get("slug") or m.get("id") for m in items if isinstance(m, dict) and m.get("visibility", "list") == "list"]

    async def check_health(self) -> HealthResult:
        try:
            await self.list_models()
        except NeedsLogin as exc:
            return HealthResult(False, "needs_login", str(exc))
        except (AdapterError, httpx.HTTPError) as exc:
            return HealthResult(False, "error", str(exc))
        lim = await self.get_limits_status()
        if lim.limited:
            return HealthResult(True, "usage_limited", "Codex usage limit reached", lim.reset_at)
        return HealthResult(True, "ok")

    def _capture_limits(self, headers: httpx.Headers) -> None:
        out: dict[str, Any] = {}
        for win in ("primary", "secondary"):
            used = headers.get(f"x-codex-{win}-used-percent")
            if used is None:
                continue
            out[win] = {
                "used_percent": float(used),
                "window_minutes": headers.get(f"x-codex-{win}-window-minutes"),
                "reset_at": headers.get(f"x-codex-{win}-reset-at"),
            }
        if out:
            self.last_limits = out

    async def get_limits_status(self) -> LimitsStatus:
        if not self.last_limits:
            return LimitsStatus()
        worst, reset = 0.0, None
        for w in self.last_limits.values():
            if w["used_percent"] >= worst:
                worst = w["used_percent"]
                reset = _epoch(w.get("reset_at"))
        return LimitsStatus(limited=worst >= 100, reset_at=reset if worst >= 100 else None,
                            remaining_ratio=max(0.0, 1 - worst / 100), detail=self.last_limits)

    # ------------------------------------------------------------------ send

    def _input(self, conv: ConversationRef, msg: OutgoingMessage) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for h in conv.history:
            role = "developer" if h.role == "system" else h.role
            kind = "output_text" if h.role == "assistant" else "input_text"
            items.append({"type": "message", "role": role, "content": [{"type": kind, "text": h.content}]})
        text = f"{conv.preamble}\n\n{msg.text}" if conv.preamble else msg.text
        parts: list[dict[str, Any]] = []
        for att in msg.attachments:
            if att.path is None:
                continue
            mime = att.mime or mimetypes.guess_type(att.name)[0] or "application/octet-stream"
            data = att.path.read_bytes()
            if mime.startswith("image/"):
                parts.append({"type": "input_image", "image_url": f"data:{mime};base64,{base64.b64encode(data).decode()}"})
            else:
                text += f"\n\n--- file: {att.name} ---\n{data.decode('utf-8', errors='replace')}\n--- end of {att.name} ---"
        items.append({"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}, *parts]})
        return items

    async def send(self, conversation: ConversationRef, message: OutgoingMessage) -> AsyncIterator[StreamEvent]:
        model = conversation.model if conversation.model and conversation.model not in self.models else self.cfg.default_model
        body: dict[str, Any] = {
            "model": model,
            "stream": True,
            "input": self._input(conversation, message),
            "tool_choice": "auto",
            "parallel_tool_calls": False,
            "reasoning": {"effort": conversation.options.get("reasoning_effort", self.cfg.reasoning_effort)},
            "store": False,
            "include": [],
            "prompt_cache_key": conversation.conversation_id,
        }
        t = await self.tokens()
        url = f"{self.cfg.base_url}/responses"
        for attempt in range(2):
            headers = {**self._headers(t, conversation.conversation_id), "Accept": "text/event-stream",
                       "Content-Type": "application/json"}
            try:
                async with self.client.stream("POST", url, json=body, headers=headers) as r:
                    self._capture_limits(r.headers)
                    if r.status_code == 401 and attempt == 0:
                        await r.aread()
                        t = await self.tokens(force_refresh=True)
                        continue
                    if r.status_code >= 400:
                        self._raise_for(r.status_code, await r.aread(), r.headers)
                    full: list[str] = []
                    usage: dict[str, Any] = {}
                    async for line in r.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        raw = line[5:].strip()
                        if not raw or raw == "[DONE]":
                            continue
                        try:
                            ev = json.loads(raw)
                        except ValueError:
                            continue
                        typ = ev.get("type", "")
                        if typ == "response.output_text.delta" and ev.get("delta"):
                            full.append(ev["delta"])
                            yield TextDelta(ev["delta"])
                        elif typ == "response.completed":
                            usage = (ev.get("response") or {}).get("usage") or {}
                            break
                        elif typ in ("response.failed", "error", "response.incomplete"):
                            err = (ev.get("response") or {}).get("error") or ev.get("error") or ev
                            self._raise_error_obj(err if isinstance(err, dict) else {"message": str(err)})
                    yield Done("".join(full), usage=usage)
                    return
            except httpx.HTTPError as exc:
                raise AdapterError(f"Codex request failed: {type(exc).__name__}") from exc
        raise NeedsLogin("ChatGPT rejected the session after refresh")

    def _raise_error_obj(self, err: dict[str, Any], headers: httpx.Headers | None = None) -> None:
        code = str(err.get("code") or err.get("type") or "")
        message = str(err.get("message") or code or "error")
        if "usage_limit" in code or "rate_limit" in code:
            reset = _epoch(err.get("resets_at"))
            if reset is None and err.get("resets_in_seconds") is not None:
                reset = datetime.now(UTC) + timedelta(seconds=float(err["resets_in_seconds"]))
            if reset is None and headers is not None:
                reset = _epoch(headers.get("x-codex-primary-reset-at"))
            raise UsageLimited(f"Codex usage limit: {message}", reset_at=reset)
        if code in ("invalid_api_key", "token_expired", "unauthorized"):
            raise NeedsLogin(message)
        raise AdapterError(f"Codex error {code}: {message}"[:300])

    def _raise_for(self, status: int, raw: bytes, headers: httpx.Headers) -> None:
        try:
            data = json.loads(raw) if raw else {}
        except ValueError:
            data = {}
        err = data.get("error") if isinstance(data, dict) else None
        err = err if isinstance(err, dict) else ({"message": str(data.get("detail", ""))} if isinstance(data, dict) else {})
        if status == 429:
            err.setdefault("code", "usage_limit_reached")
            self._raise_error_obj(err, headers)
        if status == 401:
            raise NeedsLogin("ChatGPT session rejected (401)")
        if status == 402:
            raise PlanInactive("ChatGPT plan does not include Codex (402)")
        if status == 403:
            raise NeedsLogin(f"ChatGPT refused access (403): {err.get('message', '')}"[:200])
        raise AdapterError(f"Codex HTTP {status}: {err.get('message', '')}"[:300])

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
