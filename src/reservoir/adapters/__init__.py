"""Adapter registry: builds the right adapter for an account row."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .base import (  # noqa: F401
    AccountHandle,
    AdapterError,
    Attachment,
    Citation,
    ConversationRef,
    Done,
    HealthResult,
    HistoryItem,
    LimitsStatus,
    NeedsLogin,
    OutgoingMessage,
    PlanInactive,
    RemoteRef,
    SessionAdapter,
    SessionStore,
    Stalled,
    StreamEvent,
    TextDelta,
    UsageLimited,
)

ADAPTER_KINDS = ("browser", "kimi_code", "codex", "demo")

ADAPTER_MODELS = {
    "browser": ("kimi", "kimi-search"),
    "kimi_code": ("kimi-for-coding", "kimi-code"),
    "codex": ("codex",),
    "demo": ("demo",),
}

ADAPTER_LABELS = {
    "browser": "Kimi chat (kimi.com browser session)",
    "kimi_code": "Kimi Code (device sign-in)",
    "codex": "ChatGPT / Codex (Plus or Pro sign-in)",
    "demo": "Demo (simulated, for testing)",
}


def adapter_for_model(model: str) -> str:
    m = (model or "kimi").lower()
    for kind, models in ADAPTER_MODELS.items():
        if m in models:
            return kind
    if m.startswith(("gpt-", "codex", "o3", "o4")):
        return "codex"
    if "code" in m or "coding" in m:
        return "kimi_code"
    return "browser"


@dataclass
class AdapterDeps:
    store: SessionStore
    vault: Any = None  # ProfileVault
    selectors: Any = None  # SelectorConfig
    runtime: Any = None  # BrowserRuntime
    browser_options: Any = None  # BrowserOptions
    kimi_code_config: Any = None  # KimiCodeConfig
    codex_config: Any = None  # CodexConfig
    extra: dict[str, Any] = field(default_factory=dict)
    #: test hook: kind -> factory(account, deps) -> SessionAdapter
    factories: dict[str, Any] = field(default_factory=dict)


def build_adapter(account: AccountHandle, deps: AdapterDeps) -> SessionAdapter:
    if account.adapter in deps.factories:
        return deps.factories[account.adapter](account, deps)
    if account.adapter == "kimi_code":
        from .kimi_code import KimiCodeAdapter

        return KimiCodeAdapter(account, deps.store, deps.kimi_code_config)
    if account.adapter == "browser":
        from .browser import BrowserAdapter

        return BrowserAdapter(account, deps.vault, deps.selectors, deps.runtime, deps.browser_options)
    if account.adapter == "codex":
        from .codex import CodexAdapter

        return CodexAdapter(account, deps.store, deps.codex_config)
    if account.adapter == "demo":
        from .demo import DemoAdapter

        return DemoAdapter(account, deps.store)
    raise ValueError(f"unknown adapter type: {account.adapter}")
