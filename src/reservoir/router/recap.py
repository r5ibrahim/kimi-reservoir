"""Condensed recap injected when a conversation moves to an account that has not seen it.

Deterministic (no extra model call): system instructions, then turns oldest -> newest, where
the most recent turns are kept (nearly) verbatim and older ones are clipped, all within a
character budget. Older turns that do not fit are summarised as a count.
"""

from __future__ import annotations

from ..adapters.base import HistoryItem

HEADER = (
    "[Context recap: this conversation began in an earlier session. Treat the recap as shared "
    "history and continue naturally from it. Do not mention the recap.]"
)
UPDATE_HEADER = "[Context update: the conversation continued in another session. These turns happened since your last reply.]"
FOOTER = "[End of recap. The user's new message follows.]"


def _clip(text: str, n: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= n else text[: max(0, n - 1)].rstrip() + "…"


def build_recap(items: list[HistoryItem], budget: int = 6000, *, update: bool = False) -> str:
    if not items:
        return ""
    system = [i.content for i in items if i.role == "system" and i.content.strip()]
    turns = [i for i in items if i.role != "system" and i.content.strip()]
    parts: list[str] = [UPDATE_HEADER if update else HEADER]
    if system and not update:
        parts.append("Standing instructions: " + _clip(" ".join(system), min(1500, budget // 4)))
    used = sum(len(p) for p in parts) + len(FOOTER) + 64
    remaining = max(200, budget - used)

    rendered: list[str] = []
    for age, item in enumerate(reversed(turns)):
        # newest 2 turns get up to 1500 chars, next 4 up to 600, older 200
        cap = 1500 if age < 2 else 600 if age < 6 else 200
        line = f"{'User' if item.role == 'user' else 'Assistant'}: {_clip(item.content, cap)}"
        if len(line) + 1 > remaining:
            break
        rendered.append(line)
        remaining -= len(line) + 1
    omitted = len(turns) - len(rendered)
    if omitted:
        parts.append(f"({omitted} earlier turn{'s' if omitted != 1 else ''} omitted)")
    parts.extend(reversed(rendered))
    parts.append(FOOTER)
    return "\n".join(parts)
