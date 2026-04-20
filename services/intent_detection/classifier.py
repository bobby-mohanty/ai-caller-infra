"""Two-tier intent classifier: fast regex heuristics → zero-shot NLI fallback."""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache

from shared.schemas.intent import IntentEnum
from shared.utils.logging import get_logger

log = get_logger("intent.classifier")

# ── Tier 1: Regex heuristics (sub-millisecond, no model needed) ──────────────

_YES_PATTERNS = re.compile(
    r"\b(yes|yeah|yep|sure|absolutely|correct|definitely|ok|okay|sounds good|"
    r"i('d| would) (like|love|want)|go ahead|please do|that('s| is) fine)\b",
    re.IGNORECASE,
)
_NO_PATTERNS = re.compile(
    r"\b(no|nope|not interested|don'?t|do not|decline|reject|"
    r"i('m| am) (not|fine|good)|not now|maybe later|remove me)\b",
    re.IGNORECASE,
)
_CALLBACK_PATTERNS = re.compile(
    r"\b(call (me )?back|call again|later|tomorrow|next week|busy right now|"
    r"not a good time|can you (call|try) later)\b",
    re.IGNORECASE,
)
_ESCALATION_PATTERNS = re.compile(
    r"\b(speak (to|with) (a )?(human|agent|person|representative|supervisor|manager)|"
    r"transfer me|escalate|real person|stop calling|complaint|report)\b",
    re.IGNORECASE,
)
_QUESTION_PATTERNS = re.compile(
    r"(\?|what|how|why|when|where|who|tell me|explain|clarify|i (don'?t )?understand|"
    r"what (does|is|are)|can you explain)",
    re.IGNORECASE,
)


@dataclass
class ClassificationResult:
    intent: IntentEnum
    confidence: float
    method: str


def _regex_classify(text: str) -> ClassificationResult | None:
    """Returns a high-confidence result if a clear pattern matches, else None."""
    if _ESCALATION_PATTERNS.search(text):
        return ClassificationResult(IntentEnum.ESCALATION, 0.95, "regex_heuristic")
    if _CALLBACK_PATTERNS.search(text):
        return ClassificationResult(IntentEnum.CALLBACK, 0.90, "regex_heuristic")
    if _YES_PATTERNS.search(text) and not _NO_PATTERNS.search(text):
        return ClassificationResult(IntentEnum.YES, 0.90, "regex_heuristic")
    if _NO_PATTERNS.search(text) and not _YES_PATTERNS.search(text):
        return ClassificationResult(IntentEnum.NO, 0.90, "regex_heuristic")
    if _QUESTION_PATTERNS.search(text):
        return ClassificationResult(IntentEnum.QUESTION, 0.80, "regex_heuristic")
    return None


# ── Tier 2: Zero-shot NLI model (loaded once) ─────────────────────────────────

_CANDIDATE_LABELS = ["yes agreement", "no refusal", "question inquiry", "callback request", "escalation request"]
_LABEL_TO_INTENT: dict[str, IntentEnum] = {
    "yes agreement": IntentEnum.YES,
    "no refusal": IntentEnum.NO,
    "question inquiry": IntentEnum.QUESTION,
    "callback request": IntentEnum.CALLBACK,
    "escalation request": IntentEnum.ESCALATION,
}


@lru_cache(maxsize=1)
def _get_nli_pipeline():  # type: ignore[return]
    """Lazily load the HuggingFace zero-shot pipeline."""
    try:
        from transformers import pipeline  # type: ignore[import]
        return pipeline(
            "zero-shot-classification",
            model="cross-encoder/nli-MiniLM2-L6-H768",
            device=-1,  # CPU; override with device=0 for GPU pod
        )
    except Exception as exc:
        log.warn("nli_model_load_failed", error=str(exc))
        return None


async def classify_intent(text: str) -> ClassificationResult:
    """Classify caller intent. Regex first, NLI if ambiguous."""
    if not text.strip():
        return ClassificationResult(IntentEnum.SILENCE, 1.0, "empty_text")

    fast_result = _regex_classify(text)
    if fast_result and fast_result.confidence >= 0.90:
        return fast_result

    pipe = _get_nli_pipeline()
    if pipe is None:
        if fast_result:
            return fast_result
        return ClassificationResult(IntentEnum.UNKNOWN, 0.3, "regex_heuristic")

    try:
        import asyncio
        result = await asyncio.to_thread(
            pipe, text, _CANDIDATE_LABELS, multi_label=False
        )
        top_label: str = result["labels"][0]
        top_score: float = result["scores"][0]
        intent = _LABEL_TO_INTENT.get(top_label, IntentEnum.UNKNOWN)
        return ClassificationResult(intent, top_score, "zero_shot_nli")
    except Exception as exc:
        log.error("nli_classify_error", error=str(exc))
        if fast_result:
            return fast_result
        return ClassificationResult(IntentEnum.UNKNOWN, 0.3, "fallback")
