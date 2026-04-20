"""Integration tests for the full call event pipeline.

These tests use fakeredis and mock Kafka producers to verify the
end-to-end event flow without external dependencies.

Run against the local dev stack:
    pytest tests/integration/ -v --timeout=30
"""

from __future__ import annotations

import asyncio
import base64
import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from services.conversation_state.state_store import ConversationStateStore
from services.traffic_controller.monitor_loop import TrafficMonitorLoop
from shared.schemas.audio_stream import AudioStreamInEvent
from shared.schemas.call_schedule import CallPriority, CallScheduleEvent
from shared.schemas.intent import CallIntentEvent, IntentEnum
from shared.schemas.llm import ConversationStage, LLMRequestEvent
from shared.schemas.tts import TTSOutputEvent


def _sid() -> str:
    return str(uuid.uuid4())


# ── State Store lifecycle tests ───────────────────────────────────────────────

class TestCallSessionLifecycle:
    @pytest.mark.asyncio
    async def test_full_session_lifecycle(self, fake_redis):
        store = ConversationStateStore(redis_url="redis://localhost", ttl_seconds=60)
        store._redis = fake_redis

        session_id = _sid()

        # Create
        state = await store.create_session(session_id, "cust-001", "camp-001")
        assert state.session_id == session_id
        assert state.conversation_stage == "intro"

        # Update stage after intent
        state.update(conversation_stage="offer", last_intent=IntentEnum.QUESTION)
        state.append_transcript("What is the interest rate?")
        await store.update_session(state)

        # Verify persistence
        fetched = await store.get_session(session_id)
        assert fetched.conversation_stage == "offer"
        assert "What is the interest rate?" in fetched.transcript_buffer

        # Simulate closing
        state2 = await store.get_session(session_id)
        state2.update(conversation_stage="closing")
        await store.update_session(state2)
        assert (await store.get_session(session_id)).conversation_stage == "closing"

        # Cleanup
        await store.delete_session(session_id)
        assert await store.get_session(session_id) is None


# ── Traffic Controller threshold tests ────────────────────────────────────────

class TestTrafficMonitorThresholds:
    @pytest.mark.asyncio
    async def test_fallback_activated_on_high_latency(self, fake_redis):
        monitor = TrafficMonitorLoop()
        monitor._redis = fake_redis

        # Push 100 samples where p95 = 1500ms (above 1200ms threshold)
        latencies = [500.0] * 5 + [1500.0] * 95
        for lat in latencies:
            await fake_redis.lpush("metrics:stt:latency_ms", str(lat))

        await monitor._check()

        fallback = await fake_redis.get("global:stt_fallback_active")
        assert fallback == "1", "Fallback should be active when p95 > 1200ms"

    @pytest.mark.asyncio
    async def test_degraded_mode_on_very_high_latency(self, fake_redis):
        monitor = TrafficMonitorLoop()
        monitor._redis = fake_redis

        # Push samples where p95 = 2000ms (above 1800ms degraded threshold)
        latencies = [2000.0] * 100
        for lat in latencies:
            await fake_redis.lpush("metrics:stt:latency_ms", str(lat))

        await monitor._check()

        degraded = await fake_redis.get("global:degraded_mode_active")
        assert degraded == "1", "Degraded mode should activate at p95 > 1800ms"

    @pytest.mark.asyncio
    async def test_normal_mode_restored_after_consecutive_ok(self, fake_redis):
        monitor = TrafficMonitorLoop()
        monitor._redis = fake_redis

        # Start in fallback
        await fake_redis.set("global:stt_fallback_active", "1")
        await fake_redis.set("global:degraded_mode_active", "0")

        # Push 100 healthy samples (p95 = 400ms)
        for _ in range(100):
            await fake_redis.lpush("metrics:stt:latency_ms", "400")

        # Need _RECOVERY_CHECKS (5) consecutive passing checks
        for _ in range(5):
            await monitor._check()

        fallback = await fake_redis.get("global:stt_fallback_active")
        assert fallback == "0", "Fallback should clear after 5 consecutive healthy checks"


# ── LLM Orchestrator branch logic ─────────────────────────────────────────────

class TestLLMOrchestratorBranching:
    """Test deterministic YES/NO branches bypass LLM calls."""

    @pytest.mark.asyncio
    async def test_yes_intent_emits_tts_without_llm(self):
        from services.llm_orchestrator.kafka_consumer import LLMOrchestratorConsumer

        consumer = LLMOrchestratorConsumer.__new__(LLMOrchestratorConsumer)
        consumer._producer = AsyncMock()
        consumer._http = AsyncMock()
        consumer._http.get = AsyncMock(
            return_value=MagicMock(status_code=200, json=lambda: {"conversation_stage": "offer"})
        )
        consumer._http.patch = AsyncMock(return_value=MagicMock(status_code=200))
        consumer._http.post = AsyncMock(return_value=MagicMock(status_code=200, json=lambda: {"chunks": []}))

        session_id = _sid()
        intent_event = CallIntentEvent(
            call_session_id=session_id,
            intent=IntentEnum.YES,
            confidence=0.95,
            raw_text="Yes, I'd like that.",
        )

        await consumer._handle_intent(intent_event)

        # Should have produced to call.tts.output
        call_args = consumer._producer.produce.call_args
        assert call_args[0][0] == "call.tts.output" or call_args[1].get("topic") == "call.tts.output"
        # Should NOT have produced to call.llm.request
        for call in consumer._producer.produce.call_args_list:
            args = call[0]
            assert args[0] != "call.llm.request", "YES intent must not trigger LLM"

    @pytest.mark.asyncio
    async def test_question_intent_emits_llm_request(self):
        from services.llm_orchestrator.kafka_consumer import LLMOrchestratorConsumer

        consumer = LLMOrchestratorConsumer.__new__(LLMOrchestratorConsumer)
        consumer._producer = AsyncMock()
        consumer._http = AsyncMock()
        consumer._http.get = AsyncMock(
            return_value=MagicMock(
                status_code=200,
                json=lambda: {
                    "conversation_stage": "offer",
                    "transcript_buffer": [],
                },
            )
        )
        consumer._http.patch = AsyncMock(return_value=MagicMock(status_code=200))
        consumer._http.post = AsyncMock(
            return_value=MagicMock(
                status_code=200, json=lambda: {"chunks": ["Rate is 5%"]}
            )
        )

        session_id = _sid()
        intent_event = CallIntentEvent(
            call_session_id=session_id,
            intent=IntentEnum.QUESTION,
            confidence=0.88,
            raw_text="What is the interest rate on this account?",
        )

        await consumer._handle_intent(intent_event)

        topics_produced = [call[0][0] for call in consumer._producer.produce.call_args_list]
        assert "call.llm.request" in topics_produced, "QUESTION intent must produce to call.llm.request"


# ── Schema serialisation round-trip ───────────────────────────────────────────

class TestSchemaRoundTrip:
    def test_call_schedule_json_roundtrip(self):
        event = CallScheduleEvent(
            call_session_id=_sid(),
            batch_id="batch-001",
            campaign_id="camp-001",
            customer_id="cust-token-abc",
            phone_number_token="tok-xyz",
            cluster_mapping="fs-cluster-us-east-1",
            priority=CallPriority.HIGH,
            retry_count=1,
            max_attempts=3,
            scheduled_at_epoch_ms=1_700_000_000_000,
        )
        serialised = event.model_dump_json()
        restored = CallScheduleEvent.model_validate_json(serialised)
        assert restored.call_session_id == event.call_session_id
        assert restored.priority == CallPriority.HIGH
        assert restored.retry_count == 1

    def test_audio_stream_roundtrip(self):
        raw = b"\x00\x01\x02\x03" * 256
        event = AudioStreamInEvent(
            call_session_id=_sid(),
            chunk_index=42,
            audio_bytes_b64=base64.b64encode(raw).decode(),
        )
        restored = AudioStreamInEvent.model_validate_json(event.model_dump_json())
        assert restored.chunk_index == 42
        recovered = base64.b64decode(restored.audio_bytes_b64)
        assert recovered == raw
