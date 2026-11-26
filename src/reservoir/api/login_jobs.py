"""Background sign-in jobs so accounts can be added / re-logged-in from the web UI.

A job runs the adapter's official login flow and publishes what the human needs to see
(a URL and maybe a one-time code) for the page to show. The human signs in on the real site;
this process never sees passwords.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from ..pool import accounts as acct_ops

log = logging.getLogger(__name__)

HINTS = {
    "browser": "A browser window opened on the computer running the server. Log in to kimi.com there; "
    "it closes by itself once you're logged in.",
    "kimi_code": "Open the link, sign in to Kimi and approve this device.",
    "codex": "Open the link, sign in with your ChatGPT account and enter the code.",
    "codex_browser": "Open the link in a browser ON THIS COMPUTER and sign in with ChatGPT. "
    "You'll be sent back to 127.0.0.1:1455 automatically.",
    "demo": "Demo account: no real sign-in needed.",
}


@dataclass
class LoginJob:
    id: str
    label: str
    adapter: str
    method: str
    kind: str  # add | relogin
    status: str = "starting"  # starting | waiting_for_you | checking | done | failed
    url: str = ""
    user_code: str = ""
    expires_in: int | None = None
    message: str = ""
    hint: str = ""
    health: str = ""
    created: float = field(default_factory=time.time)
    finished: float | None = None

    def view(self) -> dict[str, Any]:
        return asdict(self)


class LoginJobs:
    def __init__(self, runtime: Any, on_change: Any = None):
        self.rt = runtime
        self.on_change = on_change or (lambda: None)
        self.jobs: dict[str, LoginJob] = {}
        self._tasks: set[asyncio.Task] = set()

    def get(self, job_id: str) -> LoginJob | None:
        return self.jobs.get(job_id)

    def _spawn(self, job: LoginJob, coro: Any) -> LoginJob:
        self.jobs[job.id] = job
        t = asyncio.create_task(self._run(job, coro))
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return job

    def _prompt(self, job: LoginJob):
        def _p(url: str, code: str | None, expires_in: int | None) -> None:
            job.url, job.user_code, job.expires_in = url or "", code or "", expires_in
            job.status = "waiting_for_you"
        return _p

    def _status(self, job: LoginJob):
        def _s(msg: str) -> None:
            job.message = msg
            if msg.startswith("Login captured"):
                job.status = "checking"
            elif job.status == "starting":
                job.status = "waiting_for_you"
        return _s

    async def _run(self, job: LoginJob, coro: Any) -> None:
        try:
            res = await coro
            job.health = res.status
            job.status = "done" if res.ok else "failed"
            job.message = "Signed in and healthy." if res.ok else f"Signed in, but the health check said: {res.detail}"
        except acct_ops.AccountExists:
            job.status, job.message = "failed", f"An account labelled {job.label} already exists."
        except asyncio.CancelledError:
            job.status, job.message = "failed", "cancelled"
            raise
        except Exception as exc:
            job.status, job.message = "failed", f"{type(exc).__name__}: {exc}"[:400]
            log.warning("login job %s (%s) failed: %s", job.id, job.label, type(exc).__name__)
        finally:
            job.finished = time.time()
            try:
                self.on_change()
            except Exception:
                pass

    def start_add(self, *, label: str, email: str, adapter: str, plan_tier: str = "", method: str = "device") -> LoginJob:
        hint_key = "codex_browser" if adapter == "codex" and method == "browser" else adapter
        job = LoginJob(uuid.uuid4().hex, label, adapter, method, "add", hint=HINTS.get(hint_key, ""))
        coro = acct_ops.add_account(
            self.rt, label=label, email=email, adapter=adapter, plan_tier=plan_tier,
            on_status=self._status(job), on_device_prompt=self._prompt(job), login_method=method,
        )
        return self._spawn(job, coro)

    def start_relogin(self, *, label: str, adapter: str, method: str = "device") -> LoginJob:
        hint_key = "codex_browser" if adapter == "codex" and method == "browser" else adapter
        job = LoginJob(uuid.uuid4().hex, label, adapter, method, "relogin", hint=HINTS.get(hint_key, ""))
        coro = acct_ops.relogin(
            self.rt, label, on_status=self._status(job), on_device_prompt=self._prompt(job),
            login_method=method, on_wait=self.on_change,
        )
        return self._spawn(job, coro)

    async def stop(self) -> None:
        for t in list(self._tasks):
            t.cancel()
