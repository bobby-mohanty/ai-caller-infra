"""PII masking utility — applied before any text is logged or sent to external APIs."""

from __future__ import annotations

import re

# Patterns ordered from most-specific to least-specific
_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("PHONE", re.compile(r"\b(\+?1[\s\-.]?)?\(?\d{3}\)?[\s\-.]?\d{3}[\s\-.]?\d{4}\b")),
    ("EMAIL", re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")),
    ("SSN", re.compile(r"\b\d{3}[-\s]?\d{2}[-\s]?\d{4}\b")),
    ("CARD", re.compile(r"\b(?:\d[ \-]?){13,16}\b")),
    ("DOB", re.compile(r"\b\d{1,2}[/\-]\d{1,2}[/\-]\d{2,4}\b")),
    ("ZIP", re.compile(r"\b\d{5}(?:-\d{4})?\b")),
    (
        "NAME",
        re.compile(
            r"\b(?:Mr|Mrs|Ms|Dr|Prof)\.?\s+[A-Z][a-z]+(?:\s+[A-Z][a-z]+)+\b"
        ),
    ),
]


def mask_pii(text: str) -> str:
    """Replace recognised PII patterns with [MASKED_<TYPE>] tokens."""
    for label, pattern in _PATTERNS:
        text = pattern.sub(f"[MASKED_{label}]", text)
    return text


def mask_dict(data: dict[str, object]) -> dict[str, object]:
    """Recursively mask string values in a dict (e.g. log payload)."""
    result: dict[str, object] = {}
    for k, v in data.items():
        if isinstance(v, str):
            result[k] = mask_pii(v)
        elif isinstance(v, dict):
            result[k] = mask_dict(v)  # type: ignore[arg-type]
        elif isinstance(v, list):
            result[k] = [mask_pii(i) if isinstance(i, str) else i for i in v]
        else:
            result[k] = v
    return result
