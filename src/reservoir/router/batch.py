"""Parallel mode: independent prompts fan out across the active set; results come back in input order.

Because batch output is not streamed to anyone while it is generated, an item that failed
mid-response can safely be re-run from scratch on another account (unlike interactive turns).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from ..adapters import adapter_for_model
from .router import ClientMessage, ErrorEvent, Final, Router, TurnRequest

MAX_ROUNDS = 3


@dataclass
class BatchItemResult:
    index: int
    status: str  # ok | error
    text: str = ""
    account: str = ""
    conversation_id: str | None = None
    error: str = ""
    error_code: str = ""
    rounds: int = 0
    citations: list[dict] = field(default_factory=list)
    attempts: list[dict] = field(default_factory=list)


def expand(prompts: list[str] | None, prompt: str | None, variations: int) -> list[str]:
    if prompts:
        return list(prompts)
    if prompt and variations > 0:
        return [prompt] * variations
    raise ValueError("give either `prompts` or `prompt` + `variations`")


async def run_batch(
    router: Router,
    prompts: list[str],
    *,
    model: str = "kimi",
    system: str = "",
    lease_id: str | None = None,
    concurrency: int | None = None,
    options: dict[str, Any] | None = None,
) -> list[BatchItemResult]:
    kind = adapter_for_model(model)
    if concurrency is None:
        live = [la for la in router.pool.live.values() if la.kind == kind]
        concurrency = max(1, sum(la.max_inflight for la in live))
    sem = asyncio.Semaphore(concurrency)
    results: list[BatchItemResult | None] = [None] * len(prompts)

    async def one(i: int, text: str) -> None:
        async with sem:
            res: BatchItemResult | None = None
            for rnd in range(1, MAX_ROUNDS + 1):
                msgs = ([ClientMessage("system", system)] if system else []) + [ClientMessage("user", text)]
                out = await router.complete_turn(
                    TurnRequest(model=model, messages=msgs, lease_id=lease_id, options=options or {},
                                task_label=f"batch item {i}")
                )
                if isinstance(out, Final):
                    res = BatchItemResult(i, "ok", out.text, out.account, out.conversation_id, rounds=rnd,
                                          citations=out.citations, attempts=out.attempts)
                    break
                assert isinstance(out, ErrorEvent)
                res = BatchItemResult(i, "error", out.partial_text, out.account, out.conversation_id,
                                      error=out.message, error_code=out.code, rounds=rnd, attempts=out.attempts)
                if out.code in ("killed", "bad_request", "no_capacity"):
                    break
            results[i] = res

    await asyncio.gather(*(one(i, p) for i, p in enumerate(prompts)))
    return [r for r in results if r is not None]
