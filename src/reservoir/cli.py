"""`pool` CLI. Works with or without the server running.

Runtime-affecting commands (scale, kill, resume, lease, health) go through the local admin API
when the server is up, and fall back to writing the database directly otherwise; the server's
reconcile loop picks those changes up within a couple of seconds.
"""

from __future__ import annotations

import asyncio
import csv
import json
import re
import sys
import threading
import webbrowser
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import typer
from rich.console import Console
from rich.table import Table

from .crypto import generate_key, store_key_in_keychain
from .db import dispose_engine, init_engine
from .db.session import ensure_pool_state
from .logging_setup import setup_logging
from .settings import get_settings

app = typer.Typer(help="kimi-reservoir: one virtual Kimi account over many of your own logged-in accounts.",
                  no_args_is_help=True)
db_app = typer.Typer(help="Database migrations.")
app.add_typer(db_app, name="db")
console = Console()


# ----------------------------------------------------------------------------- helpers


def parse_duration(text: str) -> int:
    m = re.fullmatch(r"\s*(\d+)\s*([smhd]?)\s*", text.lower())
    if not m:
        raise typer.BadParameter(f"bad duration {text!r} (use e.g. 90s, 30m, 2h, 1d)")
    n, unit = int(m.group(1)), m.group(2) or "s"
    return n * {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]


_migrated = False


def ensure_schema() -> None:
    """Bring the DB to the latest migration (idempotent, once per CLI process)."""
    global _migrated
    if _migrated:
        return
    from .db.migrate import upgrade

    get_settings().ensure_dirs()
    upgrade()
    _migrated = True


def run(coro: Any) -> Any:
    ensure_schema()

    async def _wrapped() -> Any:
        s = get_settings()
        init_engine(s.db_url)
        await ensure_pool_state(s.active_n)
        try:
            return await coro
        finally:
            await dispose_engine()

    return asyncio.run(_wrapped())


def api_base() -> str:
    s = get_settings()
    host = "127.0.0.1" if s.host in ("0.0.0.0", "::") else s.host
    return f"http://{host}:{s.port}"


def api_headers() -> dict[str, str]:
    tok = get_settings().api_token
    return {"Authorization": f"Bearer {tok}"} if tok else {}


def api_call(method: str, path: str, **kw: Any) -> httpx.Response | None:
    """Call the running server; None if it is not reachable."""
    try:
        r = httpx.request(method, api_base() + path, headers=api_headers(), timeout=kw.pop("timeout", 30), **kw)
    except httpx.HTTPError:
        return None
    return r


def _runtime(headless: bool | None = None):
    from .runtime import build_runtime

    return build_runtime(get_settings(), headless=headless)


class EnterSignal:
    """Lets the user press Enter in the terminal to say 'I'm logged in'."""

    def __init__(self) -> None:
        self._flag = threading.Event()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        try:
            sys.stdin.readline()
        except Exception:
            return
        self._flag.set()

    async def __call__(self) -> bool:
        if self._flag.is_set():
            self._flag.clear()
            threading.Thread(target=self._read, daemon=True).start()
            return True
        return False


def device_prompt(open_browser: bool):
    def _p(url: str, code: str, expires_in: int | None) -> None:
        console.print(f"\n[bold]Authorize this account in a browser where you are logged in to Kimi:[/bold]\n  {url}")
        console.print(f"  user code: [bold cyan]{code}[/bold cyan]" + (f"  (expires in {expires_in // 60} min)" if expires_in else ""))
        console.print("  Waiting for approval...")
        if open_browser:
            webbrowser.open(url)

    return _p


# ----------------------------------------------------------------------------- setup


@app.command()
def keygen(keychain: bool = typer.Option(False, help="Store the key in the OS keychain instead of printing it.")):
    """Generate a new AES-256-GCM master key."""
    key = generate_key()
    if keychain:
        store_key_in_keychain(key)
        console.print("Master key stored in the OS keychain (service 'kimi-reservoir').")
    else:
        console.print("Add this to your .env (keep it secret; losing it makes saved sessions unreadable):")
        console.print(f"RESERVOIR_MASTER_KEY={key}")


@db_app.command("upgrade")
def db_upgrade(revision: str = "head"):
    """Apply Alembic migrations (every CLI command also does this automatically)."""
    from .db.migrate import upgrade

    get_settings().ensure_dirs()
    upgrade(revision)
    console.print("database at", revision)


# ----------------------------------------------------------------------------- accounts


@app.command()
def add(
    label: str = typer.Option(..., help="Unique label, e.g. acct-51"),
    email: str = typer.Option("", help="Account email (for your reference)"),
    adapter: str = typer.Option("browser", help="browser | kimi_code"),
    plan: str = typer.Option("", help="Plan tier note"),
    tags: str = typer.Option("", help="Comma separated tags"),
    notes: str = typer.Option(""),
    open_browser: bool = typer.Option(True, help="kimi_code: open the device page automatically"),
):
    """Add an account: you log in once by hand; the session is saved encrypted."""
    from .pool.accounts import AccountExists, add_account

    setup_logging(get_settings().log_level)

    async def _go() -> None:
        rt = _runtime(headless=False)
        if adapter == "browser":
            console.print(f"Opening a browser window for [bold]{label}[/bold] ({email}). Log in there yourself.")
            console.print("The window closes by itself once you are logged in (or press Enter here when done).")
        try:
            res = await add_account(
                rt, label=label, email=email, adapter=adapter, plan_tier=plan,
                tags=[t.strip() for t in tags.split(",") if t.strip()], notes=notes,
                on_status=lambda m: console.print(f"[dim]{m}[/dim]"),
                done_signal=EnterSignal() if adapter == "browser" else None,
                on_device_prompt=device_prompt(open_browser),
            )
        except AccountExists:
            console.print(f"[red]label {label} already exists[/red] (use `pool login {label}` to re-login)")
            raise typer.Exit(1) from None
        finally:
            await rt.browser_runtime.stop()
        color = "green" if res.ok else "red"
        console.print(f"[{color}]{label}: health {res.status}[/{color}] {res.detail}")
        if r := api_call("POST", "/api/pool/reconcile"):
            console.print("[dim]running server notified[/dim]" if r.status_code < 400 else "")

    run(_go())


@app.command("bulk-add")
def bulk_add(
    file: Path = typer.Argument(..., help="Text file: one email per line, or CSV with label,email[,adapter]"),
    adapter: str = typer.Option("browser"),
    label_prefix: str = typer.Option("acct-"),
    start: int = typer.Option(1, help="First number for generated labels"),
    open_browser: bool = typer.Option(True),
):
    """Walk through a list of accounts, one login window at a time. Skips labels that exist."""
    from .pool.accounts import AccountExists, add_account, get_account

    setup_logging(get_settings().log_level)
    rows: list[tuple[str, str, str]] = []
    n = start
    with file.open(encoding="utf-8") as fh:
        for rec in csv.reader(fh):
            rec = [x.strip() for x in rec if x.strip()]
            if not rec or rec[0].startswith("#"):
                continue
            if len(rec) == 1:
                rows.append((f"{label_prefix}{n:02d}", rec[0], adapter))
                n += 1
            else:
                rows.append((rec[0], rec[1], rec[2] if len(rec) > 2 else adapter))

    async def _go() -> None:
        rt = _runtime(headless=False)
        ok = fail = skipped = 0
        try:
            for i, (label, email, kind) in enumerate(rows, 1):
                if await get_account(label):
                    skipped += 1
                    continue
                console.rule(f"[{i}/{len(rows)}] {label}  {email}  ({kind})")
                try:
                    res = await add_account(
                        rt, label=label, email=email, adapter=kind,
                        on_status=lambda m: console.print(f"[dim]{m}[/dim]"),
                        done_signal=EnterSignal() if kind == "browser" else None,
                        on_device_prompt=device_prompt(open_browser),
                    )
                    ok += res.ok
                    fail += not res.ok
                    console.print(f"{label}: {res.status} {res.detail}")
                except AccountExists:
                    skipped += 1
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    fail += 1
                    console.print(f"[red]{label}: {type(exc).__name__}: {exc}[/red]")
        finally:
            await rt.browser_runtime.stop()
        console.print(f"done: {ok} ok, {fail} failed, {skipped} skipped")
        api_call("POST", "/api/pool/reconcile")

    run(_go())


@app.command()
def login(label: str, open_browser: bool = typer.Option(True)):
    """Re-login an existing account by hand (e.g. after needs_login)."""
    from .pool.accounts import get_account, relogin

    setup_logging(get_settings().log_level)

    async def _go() -> None:
        row = await get_account(label)
        if row is None:
            console.print(f"[red]no account {label}[/red]")
            raise typer.Exit(1)
        rt = _runtime(headless=False)
        try:
            res = await relogin(
                rt, label, on_status=lambda m: console.print(f"[dim]{m}[/dim]"),
                done_signal=EnterSignal() if row.adapter == "browser" else None,
                on_device_prompt=device_prompt(open_browser),
            )
        finally:
            await rt.browser_runtime.stop()
        console.print(f"{label}: {res.status} {res.detail}")
        api_call("POST", "/api/pool/reconcile")

    run(_go())


def _fmt_dt(v: Any) -> str:
    if not v:
        return "-"
    if isinstance(v, str):
        v = datetime.fromisoformat(v)
    if v.tzinfo is None:
        v = v.replace(tzinfo=UTC)
    return v.astimezone().strftime("%m-%d %H:%M")


@app.command("list")
def list_cmd(status: str = typer.Option("", help="Filter by status")):
    """List accounts."""
    from .pool.accounts import list_accounts

    async def _go() -> None:
        rows = await list_accounts()
        t = Table("label", "email", "adapter", "status", "live", "today", "month", "cooldown until", "last error")
        for a in rows:
            if status and a.status != status:
                continue
            t.add_row(a.label, a.email, a.adapter, a.status, "yes" if a.is_live else "", str(a.msgs_today),
                      str(a.msgs_month), _fmt_dt(a.cooldown_until), (a.last_error or "")[:50])
        console.print(t)
        console.print(f"{len(rows)} accounts")

    run(_go())


@app.command()
def status():
    """Pool summary (from the running server if up, else the database)."""
    r = api_call("GET", "/api/pool")
    if r is not None and r.status_code == 200:
        snap = r.json()
        console.print(
            f"server: [green]up[/green]  killed: {snap['killed']}  live: {snap['live']} "
            f"(browser target {snap['targets']['browser']}, code target {snap['targets']['kimi_code']})  "
            f"total: {snap['total']}  routable: {snap['routable']}  in-flight: {snap['inflight']}"
        )
        console.print("by status:", snap["by_status"])
        return
    console.print("server: [yellow]not reachable[/yellow]; showing database")
    list_cmd(status="")


@app.command()
def enable(label: str):
    """Put a disabled/needs_login account back to idle (does not re-login)."""
    from .pool.accounts import set_status

    run(set_status(label, "idle"))
    api_call("POST", "/api/pool/reconcile")
    console.print(f"{label} -> idle")


@app.command()
def disable(label: str, reason: str = typer.Option("manually disabled")):
    """Take an account out of rotation."""
    from .pool.accounts import set_status

    run(set_status(label, "disabled", reason))
    api_call("POST", "/api/pool/reconcile")
    console.print(f"{label} -> disabled")


@app.command()
def remove(label: str, yes: bool = typer.Option(False, "--yes", help="Skip confirmation")):
    """Delete an account and its saved session."""
    from .pool.accounts import remove_account

    if not yes and not typer.confirm(f"Delete {label} and its encrypted session? This cannot be undone"):
        raise typer.Exit(1)

    async def _go() -> None:
        await remove_account(_runtime(), label)

    run(_go())
    console.print(f"{label} removed")


@app.command()
def tag(label: str, tags: str = typer.Option(None), notes: str = typer.Option(None), plan: str = typer.Option(None),
        max_inflight: int = typer.Option(None, help="Per-account in-flight limit override")):
    """Edit tags / notes / plan tier / max in-flight for an account."""
    from .pool.accounts import update_meta

    run(update_meta(label, tags=[t.strip() for t in tags.split(",")] if tags is not None else None,
                    notes=notes, plan_tier=plan, max_inflight=max_inflight))
    console.print(f"{label} updated")


@app.command("export")
def export_cmd(label: str, out: Path = typer.Option(..., help="Output file")):
    """Export a browser account's ENCRYPTED session (to move it laptop -> server; same master key)."""
    rt = _runtime()
    out.write_bytes(rt.vault.export_bytes(label))
    console.print(f"wrote {out} (still encrypted)")


@app.command("import")
def import_cmd(label: str, file: Path, email: str = typer.Option(""), plan: str = typer.Option("")):
    """Import an encrypted browser session exported with `pool export` and register the account."""
    from .db import Account, AccountStatus, session_scope
    from .pool.accounts import get_account

    async def _go() -> None:
        rt = _runtime()
        rt.vault.import_bytes(label, file.read_bytes())
        if await get_account(label) is None:
            async with session_scope() as s:
                s.add(Account(label=label, email=email, adapter="browser", plan_tier=plan, status=AccountStatus.IDLE,
                              session_path=str(rt.vault.archive_path(label))))
        console.print(f"{label} imported; run `pool health {label}` to verify")

    run(_go())


# ----------------------------------------------------------------------------- pool control


@app.command()
def scale(n: int, adapter: str = typer.Option("browser", help="browser | kimi_code")):
    """Set how many accounts are live at once."""
    r = api_call("POST", "/api/pool/scale", json={"n": n, "adapter": adapter})
    if r is not None and r.status_code < 400:
        console.print(f"{adapter} active set -> {n} (applied live)")
        return

    async def _go() -> None:
        from .db import PoolState, session_scope

        async with session_scope() as s:
            st = await s.get(PoolState, 1)
            if adapter == "kimi_code":
                st.target_active_code_n = n
            else:
                st.target_active_n = n

    run(_go())
    console.print(f"{adapter} active set -> {n} (saved; applied when the server runs)")


@app.command()
def kill(reason: str = typer.Option("manual kill from CLI")):
    """KILL SWITCH: stop all automation now (cancels in-flight turns, closes every context)."""
    s = get_settings()
    s.ensure_dirs()
    s.kill_file.write_text(reason)  # works even if API and DB are unavailable
    r = api_call("POST", "/api/kill", json={"reason": reason}, timeout=10)

    async def _go() -> None:
        from .db import PoolState, session_scope

        async with session_scope() as sess:
            st = await sess.get(PoolState, 1)
            st.kill_switch, st.kill_reason = True, reason

    try:
        run(_go())
    except Exception as exc:
        console.print(f"[yellow]DB flag not written ({exc}); KILL file is in place[/yellow]")
    console.print(f"[bold red]KILLED[/bold red] ({'server stopped automation' if r is not None else 'server not running'})")


@app.command()
def resume():
    """Release the kill switch."""
    s = get_settings()
    s.kill_file.unlink(missing_ok=True)
    r = api_call("POST", "/api/resume")

    async def _go() -> None:
        from .db import PoolState, session_scope

        async with session_scope() as sess:
            st = await sess.get(PoolState, 1)
            st.kill_switch, st.kill_reason = False, ""

    run(_go())
    console.print(f"[green]resumed[/green] ({'live' if r is not None else 'server not running'})")


@app.command()
def lease(
    k: int = typer.Argument(..., help="Number of accounts to reserve"),
    ttl: str = typer.Option("1h", help="e.g. 30m, 2h"),
    holder: str = typer.Option("", help="Who holds it (free text)"),
    note: str = typer.Option(""),
):
    """Reserve K accounts exclusively. Send requests with header X-Reservoir-Lease: <id>."""
    ttl_s = parse_duration(ttl)
    r = api_call("POST", "/api/leases", json={"k": k, "ttl_s": ttl_s, "holder": holder, "note": note})
    if r is not None:
        if r.status_code >= 400:
            console.print(f"[red]{r.json().get('detail', r.text)}[/red]")
            raise typer.Exit(1)
        console.print_json(data=r.json())
        return

    async def _go() -> dict:
        from .pool import leases as L
        from .pool.accounts import list_accounts
        from .pool.manager import view_from_row

        lm = await L.active_lease_map()
        views = [view_from_row(a, lm.get(a.id), 1) for a in await list_accounts()]
        lid, ids, exp = await L.create_lease(views, k, ttl_s, holder, note)
        return {"id": lid, "account_ids": ids, "expires_at": exp.isoformat()}

    from .pool.scheduling import NoCapacity

    try:
        console.print_json(data=run(_go()))
    except NoCapacity as exc:
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(1) from None


@app.command("lease-renew")
def lease_renew(lease_id: str, ttl: str = typer.Option("1h")):
    """Extend a lease (heartbeat). Leases you stop renewing expire on their own."""
    from .pool import leases as L

    exp = run(L.renew_lease(lease_id, parse_duration(ttl)))
    console.print(f"{lease_id} expires {exp.isoformat()}")


@app.command("lease-release")
def lease_release(lease_id: str):
    """Release a lease early."""
    from .pool import leases as L

    console.print("released" if run(L.release_lease(lease_id)) else "not found / already released")
    api_call("POST", "/api/pool/reconcile")


@app.command()
def leases(all: bool = typer.Option(False, "--all", help="Include released/expired")):
    """List leases."""
    from .pool import leases as L

    console.print_json(data=run(L.list_leases(include_released=all)))


@app.command()
def health(label: str = typer.Argument("", help="Account label; empty = all dormant idle accounts")):
    """Run a health check now."""
    if label:
        r = api_call("POST", f"/api/accounts/{label}/health", timeout=300)
        if r is not None:
            console.print_json(data=r.json())
            return

    async def _go() -> None:
        from .pool.accounts import get_account, list_accounts
        from .pool.manager import Pool

        rt = _runtime()
        pool = Pool(rt.settings, rt.deps, rt.notifier)
        await pool.refresh_views()
        rows = [await get_account(label)] if label else [a for a in await list_accounts() if a.status == "idle"]
        try:
            for a in rows:
                if a is None:
                    continue
                res = await pool.check_account(a.id)
                console.print(f"{a.label}: {res.status} {res.detail}")
        finally:
            await rt.browser_runtime.stop()

    run(_go())


@app.command("selectors-check")
def selectors_check(label: str, headed: bool = typer.Option(False)):
    """Open an account's profile and report which selector keys resolve on the live page."""
    from .adapters.browser import BrowserAdapter
    from .adapters.selectors import Resolver
    from .pool.accounts import get_account
    from .pool.manager import handle_from_row

    async def _go() -> None:
        row = await get_account(label)
        if row is None or row.adapter != "browser":
            console.print("[red]need an existing browser account[/red]")
            raise typer.Exit(1)
        rt = _runtime(headless=not headed)
        ad = BrowserAdapter(handle_from_row(row), rt.vault, rt.deps.selectors, rt.browser_runtime, rt.deps.browser_options)
        try:
            await ad._launch(headless=not headed)
            await ad._goto(ad.base_url)
            r = Resolver(ad._page, ad.cfg)
            t = Table("key", "found")
            for key in ad.cfg.locators:
                t.add_row(key, "[green]yes[/green]" if await r.find(key, visible=False) else "[red]no[/red]")
            console.print(t)
            console.print("page state:", await ad.detect_state())
        finally:
            await ad.close()
            await rt.browser_runtime.stop()

    run(_go())


# ----------------------------------------------------------------------------- server + client helpers


@app.command()
def serve(host: str = typer.Option(None), port: int = typer.Option(None), reload: bool = False):
    """Run the gateway (front door + dashboard + pool)."""
    import uvicorn

    s = get_settings()
    host = host or s.host
    port = port or s.port
    if host not in ("127.0.0.1", "localhost", "::1") and not s.api_token and not s.allow_unauthenticated_bind:
        console.print("[red]Refusing to bind a non-loopback address without RESERVOIR_API_TOKEN.[/red]")
        raise typer.Exit(2)
    setup_logging(s.log_level)
    uvicorn.run("reservoir.api.app:create_app", factory=True, host=host, port=port, reload=reload,
                log_level=s.log_level.lower())


@app.command()
def chat(prompt: str, model: str = typer.Option("kimi"), conversation: str = typer.Option("")):
    """Send one message through the running gateway and stream the reply."""
    headers = {**api_headers()}
    if conversation:
        headers["X-Conversation-Id"] = conversation
    body = {"model": model, "stream": True, "messages": [{"role": "user", "content": prompt}]}
    with httpx.stream("POST", api_base() + "/v1/chat/completions", json=body, headers=headers, timeout=None) as r:
        if r.status_code >= 400:
            console.print(f"[red]{r.read().decode()}[/red]")
            raise typer.Exit(1)
        for line in r.iter_lines():
            if line.startswith("data: ") and line != "data: [DONE]":
                d = json.loads(line[6:])
                if "error" in d:
                    console.print(f"\n[red]{d['error']}[/red]")
                    continue
                piece = d["choices"][0]["delta"].get("content")
                if piece:
                    console.print(piece, end="")
        console.print(f"\n[dim]conversation {r.headers.get('x-conversation-id')} via {r.headers.get('x-reservoir-account', '?')}[/dim]")


@app.command()
def batch(
    file: Path = typer.Argument(..., help="JSONL: one {\"prompt\": ...} per line (or plain text lines)"),
    model: str = typer.Option("kimi"),
    variations: int = typer.Option(0, help="Run the single prompt in FILE M times instead"),
    out: Path = typer.Option(None, help="Write results JSONL here"),
):
    """Parallel mode: fan prompts out across the active set; results in input order."""
    prompts: list[str] = []
    for line in file.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            prompts.append(json.loads(line)["prompt"])
        except (ValueError, KeyError, TypeError):
            prompts.append(line)
    body: dict[str, Any] = {"model": model}
    if variations:
        body.update(prompt=prompts[0], variations=variations)
    else:
        body["prompts"] = prompts
    r = httpx.post(api_base() + "/v1/batch", json=body, headers=api_headers(), timeout=None)
    if r.status_code >= 400:
        console.print(f"[red]{r.text}[/red]")
        raise typer.Exit(1)
    results = r.json()["results"]
    if out:
        out.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in results), encoding="utf-8")
    for x in results:
        console.print(f"[bold]#{x['index']}[/bold] [{x['status']}] via {x.get('account') or '-'}: {(x.get('text') or x.get('error') or '')[:200]}")


if __name__ == "__main__":
    app()
