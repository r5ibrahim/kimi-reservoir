"""BrowserAdapter against the mock chat page: streaming, logout, challenge, usage limits, stalls,
error banners, web search, uploads, recap preamble, and encrypted profile sealing."""

from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from mock_site.server import MockKimi  # noqa: E402
from reservoir.adapters.base import (  # noqa: E402
    AccountHandle,
    AdapterError,
    Attachment,
    ConversationRef,
    Done,
    NeedsLogin,
    OutgoingMessage,
    RemoteRef,
    Stalled,
    TextDelta,
    UsageLimited,
)
from reservoir.adapters.browser import BrowserAdapter, BrowserOptions, BrowserRuntime, PageState  # noqa: E402
from reservoir.adapters.selectors import SelectorConfig  # noqa: E402
from reservoir.crypto import Cipher, _decode_key, generate_key  # noqa: E402
from reservoir.vault import ProfileVault  # noqa: E402

SELECTORS = Path(__file__).resolve().parents[1] / "config" / "selectors.yaml"


def _chromium_available() -> bool:
    try:
        from playwright._impl._driver import compute_driver_executable  # noqa: F401
    except Exception:
        return False
    base = Path(os.environ.get("PLAYWRIGHT_BROWSERS_PATH", ""))
    candidates = [base] if base.name else [
        Path.home() / "AppData/Local/ms-playwright", Path.home() / ".cache/ms-playwright",
        Path.home() / "Library/Caches/ms-playwright", Path("/ms-playwright"),
    ]
    return any(c.exists() and any(c.glob("chromium*")) for c in candidates)


pytestmark = [
    pytest.mark.browser,
    pytest.mark.skipif(not _chromium_available(), reason="run `playwright install chromium`"),
]


@pytest.fixture(scope="module")
def site():
    m = MockKimi().start()
    yield m
    m.stop()


@pytest.fixture
def selectors() -> SelectorConfig:
    cfg = SelectorConfig.load(SELECTORS)
    cfg.timing.update(
        navigation_timeout_s=15, composer_timeout_s=5, first_token_timeout_s=4, stall_timeout_s=1.5,
        max_turn_s=30, poll_ms=60, settle_ms=300, settle_without_marker_ms=800, holdback_chars=4,
        upload_timeout_s=10,
    )
    return cfg


@pytest.fixture
async def adapter(site, selectors, tmp_path):
    site.mode, site.page = "normal", "logged_in"
    vault = ProfileVault(tmp_path / "sessions", tmp_path / "runtime", Cipher(_decode_key(generate_key())))
    rt = BrowserRuntime()
    ad = BrowserAdapter(
        AccountHandle(id=1, label="acct-01", email="a@b", adapter="browser"),
        vault, selectors, rt, BrowserOptions(headless=True, base_url=site.url),
    )
    yield ad
    await ad.close()
    await rt.stop()


async def run(ad, text="hello world", **kw):
    ref = kw.pop("ref", None) or ConversationRef("conv-1")
    return [e async for e in ad.send(ref, OutgoingMessage(text, **kw))]


async def test_streams_reply_and_reports_remote_chat(adapter):
    words = " ".join(f"word{i}" for i in range(40))  # ~2.4 s of streaming at 60 ms/word
    evs = await run(adapter, words)
    deltas = [e.text for e in evs if isinstance(e, TextDelta)]
    done = evs[-1]
    assert isinstance(done, Done)
    assert done.full_text == "Echo: " + words
    assert "".join(deltas) == done.full_text
    assert len(deltas) >= 2  # really streamed, not one blob
    refs = [e for e in evs if isinstance(e, RemoteRef)]
    assert refs and "/chat/c" in refs[0].ref


async def test_continues_existing_remote_chat(adapter):
    first = await run(adapter, "one")
    ref = next(e for e in first if isinstance(e, RemoteRef)).ref
    second = await run(adapter, "two", ref=ConversationRef("conv-1", remote_ref=ref))
    assert second[-1].full_text == "Echo: two"
    assert next(e for e in second if isinstance(e, RemoteRef)).ref == ref


async def test_recap_preamble_is_typed_before_message(adapter):
    evs = await run(adapter, "what now?", ref=ConversationRef("c", preamble="[Context recap] user is Ada"))
    assert evs[-1].full_text.startswith("Echo: [Context recap] user is Ada")
    assert evs[-1].full_text.endswith("what now?")


async def test_logged_out_is_needs_login(adapter, site):
    site.page = "logged_out"
    with pytest.raises(NeedsLogin):
        await adapter.start()
    h = await adapter.check_health()
    assert h.status == "needs_login" and not h.ok


async def test_challenge_is_needs_login_never_solved(adapter, site):
    site.page = "challenge"
    with pytest.raises(NeedsLogin, match="verification|challenge"):
        await adapter.start()


async def test_usage_limit_banner_with_reset_time(adapter, site):
    site.mode = "limit"
    with pytest.raises(UsageLimited) as ei:
        await run(adapter)
    assert ei.value.reset_at is not None
    assert (ei.value.reset_at.hour, ei.value.reset_at.minute) == (14, 30)


async def test_usage_limit_as_assistant_message_relative_time(adapter, site):
    site.mode = "limit_inline"
    before = datetime.now().astimezone()
    with pytest.raises(UsageLimited) as ei:
        await run(adapter)
    delta = (ei.value.reset_at - before).total_seconds()
    assert 7000 < delta < 7300  # "try again in 2 hours"


async def test_limit_after_partial_text(adapter, site):
    site.mode = "midlimit"
    got: list = []
    with pytest.raises(UsageLimited):
        async for e in adapter.send(ConversationRef("c"), OutgoingMessage("a b c d e f")):
            got.append(e)
    # router will report this as a partial response because text already streamed
    assert any(isinstance(e, TextDelta) for e in got)


async def test_error_banner(adapter, site):
    site.mode = "error"
    with pytest.raises(AdapterError) as ei:
        await run(adapter)
    assert not isinstance(ei.value, (NeedsLogin, UsageLimited))


async def test_stalled_stream(adapter, site):
    site.mode = "stall"
    with pytest.raises(Stalled):
        await run(adapter, "one two three four five six")


async def test_no_response_at_all_times_out(adapter, site):
    site.mode = "silent"
    with pytest.raises(Stalled, match="no response"):
        await run(adapter)


async def test_web_search_toggle_and_citations(adapter):
    evs = await run(adapter, "news today", web_search=True)
    done = evs[-1]
    assert "[search on]" in done.full_text
    assert [c.url for c in done.citations] == ["https://example.org/source"]
    assert [f.url for f in done.files] == ["https://files.example.org/report.pdf"]
    evs = await run(adapter, "again", web_search=False)
    assert "[search on]" not in evs[-1].full_text


async def test_file_upload(adapter, tmp_path):
    f1 = tmp_path / "notes.txt"
    f1.write_text("hello")
    f2 = tmp_path / "data.csv"
    f2.write_text("a,b")
    evs = await run(adapter, "read these", attachments=[Attachment("notes.txt", f1), Attachment("data.csv", f2)])
    assert evs[-1].full_text.endswith("files: notes.txt, data.csv")


async def test_profile_is_sealed_on_close(adapter):
    await adapter.start()
    runtime_dir = adapter.vault.runtime_path("acct-01")
    assert runtime_dir.exists()
    await adapter.close()
    assert not runtime_dir.exists()
    assert adapter.vault.archive_path("acct-01").exists()
    # waking again restores it
    await adapter.start()
    assert (await adapter.detect_state()) == PageState.LOGGED_IN


async def test_login_interactive_detects_logged_in_state(adapter, monkeypatch):
    original = adapter._launch

    async def headless_launch(headless):  # don't pop a real window in tests
        await original(True)

    monkeypatch.setattr(adapter, "_launch", headless_launch)
    msgs = []
    await adapter.login_interactive(on_status=msgs.append)
    assert msgs and "never sees your password" in msgs[0]
    assert adapter.vault.archive_path("acct-01").exists()


async def test_login_interactive_times_out_when_never_logged_in(adapter, site, monkeypatch):
    site.page = "logged_out"
    original = adapter._launch

    async def headless_launch(headless):
        await original(True)

    monkeypatch.setattr(adapter, "_launch", headless_launch)
    adapter.opts.login_timeout_s = 3
    with pytest.raises(NeedsLogin, match="timed out"):
        await adapter.login_interactive()


async def test_selectors_hot_reload(selectors, tmp_path):
    p = tmp_path / "sel.yaml"
    p.write_text(SELECTORS.read_text(encoding="utf-8"), encoding="utf-8")
    cfg = SelectorConfig.load(p)
    assert cfg.maybe_reload() is cfg
    os.utime(p, (p.stat().st_atime, p.stat().st_mtime + 5))
    assert cfg.maybe_reload() is not cfg


def test_selectors_validation(tmp_path):
    p = tmp_path / "bad.yaml"
    p.write_text("locators:\n  composer:\n    - {role: textbox, css: x}\n")
    with pytest.raises(ValueError):
        SelectorConfig.load(p)


async def test_web_search_hint_when_site_has_no_toggle(adapter):
    adapter.cfg.locators["web_search_toggle"] = [{"css": "#no-such-toggle"}]
    adapter.cfg.site["web_search_hint"] = "SEARCH THE WEB: "
    evs = await run(adapter, "latest news", web_search=True)
    assert evs[-1].full_text == "Echo: SEARCH THE WEB: latest news"
    evs = await run(adapter, "plain", web_search=False)
    assert evs[-1].full_text == "Echo: plain"
