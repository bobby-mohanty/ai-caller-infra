"""call.audit.log schema — append-only compliance trail."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any

from pydantic import Field

from .base import BaseEvent


class AuditEventType(StrEnum):
    CALL_SCHEDULED = "CALL_SCHEDULED"
    CALL_INITIATED = "CALL_INITIATED"
    CALL_FAILED = "CALL_FAILED"
    CALL_COMPLETED = "CALL_COMPLETED"
    TRANSCRIPTION_FINAL = "TRANSCRIPTION_FINAL"
    INTENT_DETECTED = "INTENT_DETECTED"
    LLM_REQUEST = "LLM_REQUEST"
    LLM_RESPONSE = "LLM_RESPONSE"
    TTS_GENERATED = "TTS_GENERATED"
    STT_FALLBACK_TRIGGERED = "STT_FALLBACK_TRIGGERED"
    LLM_FALLBACK_TRIGGERED = "LLM_FALLBACK_TRIGGERED"
    ADMISSION_DENIED = "ADMISSION_DENIED"
    CONSENT_RECORDED = "CONSENT_RECORDED"
    ERROR = "ERROR"


class AuditLogEvent(BaseEvent):
    """Immutable audit trail entry for compliance and forensics.

    Topic: call.audit.log
    This event MUST NOT contain raw PII. All customer fields are tokens.
    """

    event_type: AuditEventType
    service_name: Annotated[
        str,
        Field(description="Originating microservice name"),
    ]
    customer_id: str
    campaign_id: str
    batch_id: str = ""
    payload_summary: Annotated[
        dict[str, Any],
        Field(
            description=(
                "Non-PII metadata about the event. "
                "Caller transcript text must be PII-masked before inclusion."
            )
        ),
    ] = Field(default_factory=dict)
    severity: Annotated[str, Field(pattern="^(INFO|WARN|ERROR|CRITICAL)$")] = "INFO"
    duration_ms: int | None = None
    error_code: str | None = None
    error_message: str | None = None
