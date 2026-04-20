"""call.llm.request and call.llm.response schemas."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import Field

from .base import BaseEvent


class ConversationStage(StrEnum):
    INTRO = "intro"
    OFFER = "offer"
    OBJECTION = "objection"
    CLOSING = "closing"
    ESCALATION = "escalation"


class LLMMessage(BaseEvent):
    """Single message in the conversation history buffer."""

    role: Annotated[str, Field(pattern="^(system|user|assistant)$")]
    content: Annotated[str, Field(max_length=16384)]

    # Override mandatory BaseEvent fields as optional for embedded use
    call_session_id: str = ""
    trace_id: str = ""


class LLMRequestEvent(BaseEvent):
    """Triggers an LLM inference call.

    Topic: call.llm.request
    Only emitted when intent is QUESTION, ESCALATION, or OBJECTION — never
    for YES/NO paths (handled by deterministic branch logic).
    """

    conversation_stage: ConversationStage
    messages: list[LLMMessage] = Field(
        description="Full conversation history for the current turn"
    )
    rag_context: Annotated[
        list[str],
        Field(
            max_length=5,
            description="Top-K RAG chunks retrieved for this turn",
        ),
    ] = []
    preferred_engine: Annotated[
        str,
        Field(description="'gemini' | 'vllm_mistral' | 'vllm_llama3'"),
    ] = "gemini"
    max_tokens: Annotated[int, Field(ge=50, le=1024)] = 256
    temperature: Annotated[float, Field(ge=0.0, le=1.0)] = 0.4
    conversation_turn: int = 0


class LLMResponseEvent(BaseEvent):
    """LLM response ready for TTS synthesis.

    Topic: call.llm.response
    """

    response_text: Annotated[str, Field(max_length=4096)]
    engine_used: str
    latency_ms: Annotated[int, Field(ge=0)]
    input_tokens: int = 0
    output_tokens: int = 0
    conversation_stage: ConversationStage
    conversation_turn: int = 0
    is_fallback: bool = False
