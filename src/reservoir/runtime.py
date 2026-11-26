"""Wires settings -> cipher, vault, selectors, adapter deps. Shared by the server and the CLI."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import resources
from pathlib import Path

from .adapters import AdapterDeps
from .adapters.browser import BrowserOptions, BrowserRuntime
from .adapters.codex import CodexConfig
from .adapters.kimi_code import KimiCodeConfig
from .adapters.selectors import SelectorConfig
from .crypto import Cipher, get_cipher
from .notify import Notifier
from .pool.store import DbSessionStore
from .settings import Settings
from .vault import ProfileVault


def selectors_path(settings: Settings) -> Path:
    p = settings.selectors_file
    if p.exists():
        return p
    # fall back to the copy packaged with the wheel
    packaged = resources.files("reservoir").joinpath("_default_config/selectors.yaml")
    return Path(str(packaged))


@dataclass
class Runtime:
    settings: Settings
    cipher: Cipher
    vault: ProfileVault
    deps: AdapterDeps
    notifier: Notifier
    browser_runtime: BrowserRuntime


def build_runtime(settings: Settings, cipher: Cipher | None = None, headless: bool | None = None) -> Runtime:
    settings.ensure_dirs()
    cipher = cipher or get_cipher()
    vault = ProfileVault(settings.sessions_dir, settings.runtime_dir, cipher)
    browser_rt = BrowserRuntime()
    deps = AdapterDeps(
        store=DbSessionStore(cipher),
        vault=vault,
        selectors=SelectorConfig.load(selectors_path(settings)),
        runtime=browser_rt,
        browser_options=BrowserOptions(
            headless=settings.headless if headless is None else headless,
            channel=settings.browser_channel,
            base_url="" if settings.kimi_base_url.rstrip("/") == "https://www.kimi.com" else settings.kimi_base_url,
            login_timeout_s=settings.login_timeout_s,
        ),
        kimi_code_config=KimiCodeConfig(
            oauth_host=settings.kimi_code_oauth_host,
            base_url=settings.kimi_code_base_url,
            client_id=settings.kimi_code_client_id,
            cli_version=settings.kimi_code_cli_version,
            model=settings.kimi_code_model,
        ),
        codex_config=CodexConfig(
            issuer=settings.codex_issuer,
            client_id=settings.codex_client_id,
            base_url=settings.codex_base_url,
            client_version=settings.codex_client_version,
            default_model=settings.codex_model,
            reasoning_effort=settings.codex_reasoning_effort,
            login_timeout_s=settings.login_timeout_s,
        ),
    )
    notifier = Notifier(settings.webhook_url, settings.desktop_notifications)
    return Runtime(settings, cipher, vault, deps, notifier, browser_rt)
