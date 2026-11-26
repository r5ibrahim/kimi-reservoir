"""Runtime configuration (env vars prefixed RESERVOIR_, or a .env file)."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RESERVOIR_", env_file=".env", extra="ignore")

    data_dir: Path = Path("./data")
    database_url: str = ""

    master_key: str = ""
    master_key_file: str = ""

    host: str = "127.0.0.1"
    port: int = 8787
    api_token: str = ""
    # Docker: the app binds 0.0.0.0 inside the container while compose publishes the port on
    # 127.0.0.1 only. Set this to true ONLY in that situation to allow running without a token.
    allow_unauthenticated_bind: bool = False

    active_n: int = 20
    max_inflight_per_account: int = 1
    routing_strategy: str = "sticky"
    max_attempts: int = 3
    acquire_timeout_s: float = 120.0
    reconcile_interval_s: float = 2.0

    cooldown_base_s: int = 1800
    cooldown_max_s: int = 21600

    health_interval_s: int = 21600
    health_concurrency: int = 2

    selectors_file: Path = Path("./config/selectors.yaml")
    headless: bool = True
    kimi_base_url: str = "https://www.kimi.com/"
    browser_channel: str = ""  # "" = bundled Chromium; "chrome" = installed Chrome
    login_timeout_s: int = 900
    # Close and reopen an idle live browser context after this many seconds (memory hygiene). 0 = never.
    recycle_after_s: int = 21600

    kimi_code_oauth_host: str = "https://auth.kimi.com"
    kimi_code_base_url: str = "https://api.kimi.com/coding/v1"
    kimi_code_client_id: str = "17e5f671-d194-4dfb-9706-5516cb48c098"
    kimi_code_cli_version: str = "2.8.0"
    kimi_code_model: str = "kimi-for-coding"

    codex_issuer: str = "https://auth.openai.com"
    codex_client_id: str = "app_EMoamEEZ73f0CkXaXp7hrann"
    codex_base_url: str = "https://chatgpt.com/backend-api/codex"
    codex_client_version: str = "0.171.0"
    codex_model: str = "gpt-6.2-sol"
    codex_reasoning_effort: str = "low"

    webhook_url: str = ""
    desktop_notifications: bool = False
    low_capacity_threshold: int = 5
    mass_cooldown_fraction: float = 0.3

    recap_char_budget: int = 6000
    log_level: str = "INFO"

    @property
    def db_url(self) -> str:
        if self.database_url:
            return self.database_url
        return f"sqlite+aiosqlite:///{(self.data_dir / 'reservoir.db').as_posix()}"

    @property
    def sessions_dir(self) -> Path:
        return self.data_dir / "sessions"

    @property
    def runtime_dir(self) -> Path:
        return self.data_dir / "runtime"

    @property
    def kill_file(self) -> Path:
        return self.data_dir / "KILL"

    @property
    def is_loopback(self) -> bool:
        return self.host in LOOPBACK_HOSTS

    @property
    def bind_is_safe(self) -> bool:
        return self.is_loopback or bool(self.api_token) or self.allow_unauthenticated_bind

    def ensure_dirs(self) -> None:
        for d in (self.data_dir, self.sessions_dir, self.runtime_dir):
            d.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings() -> Settings:
    return Settings()


def reset_settings_cache() -> None:
    get_settings.cache_clear()
