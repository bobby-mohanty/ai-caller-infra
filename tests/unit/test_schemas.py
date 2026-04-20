"""Unit tests for all Kafka event schemas."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from shared.schemas.audio_stream import AudioStreamInEvent
from shared.schemas.call_lifecycle import CallFailedEvent, CallFailureReason, CallInitiatedEvent
from shared.schemas.call_schedule import CallPriority, CallScheduleEvent
from shared.schemas.intent import CallIntentEvent, IntentEnum
from shared.schemas.llm import LLMRequestEvent, LLMResponseEvent, ConversationStage
from shared.schemas.transcription import TranscriptionFinalEvent, TranscriptionPartialEvent
from shared.schemas.tts import TTSOutputEvent
from shared.schemas.audit import AuditLogEvent, AuditEventType

import base64
import uuid


def _sid() -> str:
    return str(uuid.uuid4())


class TestCallScheduleEvent:
    def test_valid(self):
        event = CallScheduleEvent(
            call_session_id=_sid(),
            batch_id="batch-001",
            campaign_id="camp-001",
            customer_id="cust-token-abc123",
            phone_number_token="token-xyz",
            cluster_mapping="fs-cluster-us-east-1",
            scheduled_at_epoch_ms=1_700_000_000_000,
        )
        assert event.priority == CallPriority.NORMAL
        assert event.retry_count == 0
        assert event.trace_id  # auto-generated

    def test_customer_id_too_long_rejected(self):
        with pytest.raises(ValidationError, match="max 64 chars"):
            CallScheduleEvent(
                call_session_id=_sid(),
                batch_id="b",
                campaign_id="c",
                customer_id="x" * 65,
                phone_number_token="t",
                cluster_mapping="fs",
                scheduled_at_epoch_ms=0,
            )

    def test_retry_count_bounds(self):
        with pytest.raises(ValidationError):
            CallScheduleEvent(
                call_session_id=_sid(),
                batch_id="b",
                campaign_id="c",
                customer_id="cust",
                phone_number_token="t",
                cluster_mapping="fs",
                scheduled_at_epoch_ms=0,
                retry_count=99,
            )


class TestAudioStreamInEvent:
    def _valid_audio_b64(self, size: int = 100) -> str:
        return base64.b64encode(b"\x00" * size).decode()

    def test_valid_chunk(self):
        event = AudioStreamInEvent(
            call_session_id=_sid(),
            chunk_index=0,
            audio_bytes_b64=self._valid_audio_b64(4096),
        )
        assert event.sample_rate_hz == 16_000

    def test_chunk_too_large_rejected(self):
        big = base64.b64encode(b"\x00" * 20_000).decode()
        with pytest.raises(ValidationError, match="too large"):
            AudioStreamInEvent(
                call_session_id=_sid(),
                chunk_index=0,
                audio_bytes_b64=big,
            )


class TestCallIntentEvent:
    def test_all_intent_values(self):
        for intent in IntentEnum:
            event = CallIntentEvent(
                call_session_id=_sid(),
                intent=intent,
                confidence=0.9,
                raw_text="test",
            )
            assert event.intent == intent

    def test_confidence_bounds(self):
        with pytest.raises(ValidationError):
            CallIntentEvent(
                call_session_id=_sid(),
                intent=IntentEnum.YES,
                confidence=1.5,
                raw_text="yes",
            )


class TestTranscriptionEvents:
    def test_partial_event(self):
        event = TranscriptionPartialEvent(
            call_session_id=_sid(),
            text="hello",
            confidence=0.85,
            chunk_index_start=0,
            chunk_index_end=2,
        )
        assert event.stt_engine == "google"

    def test_final_event_with_words(self):
        event = TranscriptionFinalEvent(
            call_session_id=_sid(),
            text="yes I agree",
            confidence=0.95,
            chunk_index_start=0,
            chunk_index_end=5,
            duration_ms=1500,
            words=[{"word": "yes", "start_time_ms": 0, "end_time_ms": 300}],
        )
        assert len(event.words) == 1


class TestLLMEvents:
    def test_request_event(self):
        from shared.schemas.llm import LLMMessage
        event = LLMRequestEvent(
            call_session_id=_sid(),
            conversation_stage=ConversationStage.OFFER,
            messages=[LLMMessage(role="user", content="Is this a good deal?")],
            rag_context=["Banks offer 5% interest"],
            max_tokens=200,
        )
        assert event.preferred_engine == "gemini"

    def test_response_event(self):
        event = LLMResponseEvent(
            call_session_id=_sid(),
            response_text="Yes, this is a great rate.",
            engine_used="gemini",
            latency_ms=450,
            conversation_stage=ConversationStage.OFFER,
        )
        assert not event.is_fallback


class TestAuditLogEvent:
    def test_valid_audit_event(self):
        event = AuditLogEvent(
            call_session_id=_sid(),
            event_type=AuditEventType.CALL_INITIATED,
            service_name="dispatcher",
            customer_id="cust-token",
            campaign_id="camp-001",
            payload_summary={"cluster": "us-east-1", "attempt": 1},
        )
        assert event.severity == "INFO"

    def test_invalid_severity(self):
        with pytest.raises(ValidationError):
            AuditLogEvent(
                call_session_id=_sid(),
                event_type=AuditEventType.ERROR,
                service_name="stt",
                customer_id="c",
                campaign_id="c",
                severity="TRACE",
            )
