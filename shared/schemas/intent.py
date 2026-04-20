"""call.intent topic schema."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import Field

from .base import BaseEvent


class IntentEnum(StrEnum):
    YES = "YES"
    NO = "NO"
    QUESTION = "QUESTION"
    CALLBACK = "CALLBACK"
    ESCALATION = "ESCALATION"
    SILENCE = "SILENCE"
    UNKNOWN = "UNKNOWN"


class CallIntentEvent(BaseEvent):
    """Classified caller intent for the current utterance.

    Topic: call.intent
    """

    intent: IntentEnum
    confidence: Annotated[float, Field(ge=0.0, le=1.0)]
    raw_text: Annotated[
        str,
        Field(max_length=8192, description="Source transcript (for audit; PII-masked upstream)"),
    ]
    classifier_model: Annotated[
        str,
        Field(description="'regex_heuristic' | 'zero_shot_nli' | 'llm_classified'"),
    ] = "zero_shot_nli"
    conversation_turn: Annotated[int, Field(ge=0, description="Dialogue turn index")] = 0
    secondary_intent: IntentEnum | None = None
    secondary_confidence: float | None = None
