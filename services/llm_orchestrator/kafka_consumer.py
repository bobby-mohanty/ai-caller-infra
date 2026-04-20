"""LLM Orchestrator Kafka consumer.

Flow:
  call.intent → [branch logic] → call.llm.request (only for QUESTION/ESCALATION)
                                → call.tts.output  (direct for YES/NO)
  call.llm.request → call.llm.response → call.tts.output
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx

from services.llm_orchestrator.gemini_client import GeminiClient
from services.llm_orchestrator.vllm_client import VLLMClient
from shared.schemas.intent import CallIntentEvent, IntentEnum
from shared.schemas.llm import ConversationStage, LLMMessage, LLMRequestEvent, LLMResponseEvent
from shared.schemas.tts import TTSOutputEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger
from shared.vault.client import VaultClient

log = get_logger("llm.consumer")

_TOPIC_INTENT = "call.intent"
_TOPIC_LLM_REQ = "call.llm.request"
_TOPIC_LLM_RESP = "call.llm.response"
_TOPIC_TTS = "call.tts.output"

_STATE_SVC_URL = os.getenv("CONVERSATION_STATE_URL", "http://conversation-state:8003")
_RAG_SVC_URL = os.getenv("RAG_SERVICE_URL", "http://rag-service:8008")

_YES_RESPONSE = "That's great! Let me get the ball rolling for you. You'll receive a confirmation shortly."
_NO_RESPONSE = "I completely understand. I'll make a note not to contact you again about this. Have a wonderful day!"
_CALLBACK_RESPONSE = "Not a problem at all. We'll try you back at a more convenient time. Take care!"


class LLMOrchestratorConsumer:
    def __init__(self) -> None:
        self._producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._dlq_producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="llm-orchestrator-group",
            topics=[_TOPIC_INTENT, _TOPIC_LLM_REQ],
            dlq_producer=self._dlq_producer,
        )
        self._http = httpx.AsyncClient(timeout=5.0)
        self._vault = VaultClient(
            vault_addr=os.environ["VAULT_ADDR"],
            role_id=os.environ["VAULT_ROLE_ID"],
            secret_id=os.environ["VAULT_SECRET_ID"],
        )
        self._gemini: GeminiClient | None = None
        self._vllm = VLLMClient()
        self._running = False

    async def _get_gemini(self) -> GeminiClient:
        if self._gemini is None:
            api_key = await self._vault.get_secret("llm/gemini", "api_key")
            self._gemini = GeminiClient(api_key=api_key)
        return self._gemini

    async def run(self) -> None:
        self._running = True
        async for raw_msg in self._consumer.messages():
            if not self._running:
                break
            asyncio.create_task(self._route(raw_msg))

    def stop(self) -> None:
        self._running = False
        self._consumer.stop()

    async def _route(self, raw_msg: dict[str, Any]) -> None:
        """Route message to intent handler or LLM request handler."""
        # Discriminate by schema fields
        if "intent" in raw_msg:
            await self._handle_intent(CallIntentEvent.model_validate(raw_msg))
        elif "messages" in raw_msg:
            await self._handle_llm_request(LLMRequestEvent.model_validate(raw_msg))

    async def _handle_intent(self, event: CallIntentEvent) -> None:
        """Branch on intent — deterministic YES/NO, LLM for QUESTION/ESCALATION."""
        session = await self._get_session(event.call_session_id)
        stage = ConversationStage(session.get("conversation_stage", "intro"))

        if event.intent in (IntentEnum.YES,):
            await self._emit_tts_direct(event, _YES_RESPONSE)
            await self._update_session(event.call_session_id, {"conversation_stage": "closing"})
            return

        if event.intent == IntentEnum.NO:
            await self._emit_tts_direct(event, _NO_RESPONSE)
            await self._update_session(event.call_session_id, {"conversation_stage": "closing"})
            return

        if event.intent == IntentEnum.CALLBACK:
            await self._emit_tts_direct(event, _CALLBACK_RESPONSE)
            return

        # QUESTION, ESCALATION, UNKNOWN → call LLM
        rag_chunks = await self._retrieve_rag(event.raw_text, event.call_session_id)
        history = session.get("transcript_buffer", [])
        messages = self._build_messages(history, event.raw_text, rag_chunks, stage)

        llm_req = LLMRequestEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            conversation_stage=stage,
            messages=messages,
            rag_context=rag_chunks,
            preferred_engine="gemini",
            conversation_turn=event.conversation_turn,
        )
        await self._producer.produce(_TOPIC_LLM_REQ, llm_req, key=event.call_session_id)
        await self._update_session(
            event.call_session_id,
            {"last_intent": event.intent, "conversation_turn": event.conversation_turn + 1},
        )

    async def _handle_llm_request(self, event: LLMRequestEvent) -> None:
        t_start = time.monotonic()
        is_fallback = False
        try:
            gemini = await self._get_gemini()
            messages_dicts = [{"role": m.role, "content": m.content} for m in event.messages]
            text, in_tok, out_tok = await gemini.generate(
                messages_dicts, event.max_tokens, event.temperature
            )
        except Exception as exc:
            log.warn("gemini_failed_falling_back", error=str(exc))
            is_fallback = True
            try:
                messages_dicts = [{"role": m.role, "content": m.content} for m in event.messages]
                text, in_tok, out_tok = await self._vllm.generate(
                    messages_dicts, event.max_tokens, event.temperature
                )
            except Exception as exc2:
                log.error("vllm_also_failed", error=str(exc2))
                text = "I apologize, let me connect you with a specialist who can help."
                in_tok, out_tok = 0, 0

        latency_ms = int((time.monotonic() - t_start) * 1000)
        resp_event = LLMResponseEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            response_text=text,
            engine_used="vllm" if is_fallback else "gemini",
            latency_ms=latency_ms,
            input_tokens=in_tok,
            output_tokens=out_tok,
            conversation_stage=event.conversation_stage,
            conversation_turn=event.conversation_turn,
            is_fallback=is_fallback,
        )
        await self._producer.produce(_TOPIC_LLM_RESP, resp_event, key=event.call_session_id)

        tts_event = TTSOutputEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            text_input=text,
            is_streaming=True,
        )
        await self._producer.produce(_TOPIC_TTS, tts_event, key=event.call_session_id)

    async def _emit_tts_direct(self, event: CallIntentEvent, text: str) -> None:
        tts_event = TTSOutputEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            text_input=text,
            is_streaming=True,
        )
        await self._producer.produce(_TOPIC_TTS, tts_event, key=event.call_session_id)

    def _build_messages(
        self,
        history: list[str],
        current_text: str,
        rag_chunks: list[str],
        stage: ConversationStage,
    ) -> list[LLMMessage]:
        system_prompt = (
            "You are a professional banking assistant making an outbound call. "
            "Be concise, empathetic, and clear. Keep responses under 3 sentences. "
            "Never mention internal systems or tools. "
        )
        if rag_chunks:
            context = "\n".join(f"- {c}" for c in rag_chunks[:3])
            system_prompt += f"\n\nRelevant product information:\n{context}"

        messages: list[LLMMessage] = [
            LLMMessage(role="system", content=system_prompt)
        ]
        for turn in history[-6:]:
            messages.append(LLMMessage(role="user", content=str(turn)))
        messages.append(LLMMessage(role="user", content=current_text))
        return messages

    async def _get_session(self, session_id: str) -> dict[str, Any]:
        try:
            resp = await self._http.get(
                f"{_STATE_SVC_URL}/v1/state/sessions/{session_id}"
            )
            if resp.status_code == 200:
                return resp.json()
        except Exception:
            pass
        return {}

    async def _update_session(self, session_id: str, fields: dict[str, Any]) -> None:
        try:
            await self._http.patch(
                f"{_STATE_SVC_URL}/v1/state/sessions/{session_id}",
                json={"fields": fields},
            )
        except Exception:
            pass

    async def _retrieve_rag(self, query: str, session_id: str) -> list[str]:
        try:
            resp = await self._http.post(
                f"{_RAG_SVC_URL}/v1/rag/retrieve",
                json={"query": query},
            )
            if resp.status_code == 200:
                return resp.json().get("chunks", [])
        except Exception:
            pass
        return []
