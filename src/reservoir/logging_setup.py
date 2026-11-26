"""Logging with secret redaction. Logs must never contain cookies or tokens."""

from __future__ import annotations

import logging
import re

_PATTERNS = [
    # Bearer / access / refresh tokens in headers, JSON or form bodies
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1[REDACTED]"),
    (
        re.compile(
            r"(?i)([\"']?(?:access_token|refresh_token|device_code|id_token|api_token|token|authorization|cookie|set-cookie|password)[\"']?\s*[:=]\s*[\"']?)[^\"'\s,;&}]+"
        ),
        r"\1[REDACTED]",
    ),
    # JWT-looking strings
    (re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), "[REDACTED_JWT]"),
]


def redact(text: str) -> str:
    for pat, repl in _PATTERNS:
        text = pat.sub(repl, text)
    return text


class RedactingFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
        except Exception:
            return True
        record.msg = redact(msg)
        record.args = ()
        return True


def setup_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    if getattr(root, "_reservoir_configured", False):
        root.setLevel(level)
        return
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s"))
    handler.addFilter(RedactingFilter())
    root.addHandler(handler)
    root.setLevel(level)
    # httpx logs full URLs at INFO; keep it quiet.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    root._reservoir_configured = True  # type: ignore[attr-defined]
