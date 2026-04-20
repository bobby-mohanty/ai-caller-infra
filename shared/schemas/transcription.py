"""call.transcription.partial and call.transcription.final schemas."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field

from .base import BaseEvent


class TranscriptionPartialEvent(BaseEvent):
    """Streaming partial transcript from STT.

    Topic: call.transcription.partial
    """

    text: Annotated[str, Field(max_length=2048, description="Partial hypothesis text")]
    confidence: Annotated[float, Field(ge=0.0, le=1.0)] = 0.0
    chunk_index_start: int
    chunk_index_end: int
    stt_engine: Annotated[str, Field(description="'google' | 'whisper'")] = "google"
    language_code: str = "en-US"


class TranscriptionFinalEvent(BaseEvent):
    """Committed final transcript for a full utterance.

    Topic: call.transcription.final
    """

    text: Annotated[str, Field(max_length=8192)]
    confidence: Annotated[float, Field(ge=0.0, le=1.0)] = 0.0
    words: list[dict[str, object]] = Field(
        default_factory=list,
        description="Word-level timing: [{word, start_time_ms, end_time_ms, confidence}]",
    )
    chunk_index_start: int
    chunk_index_end: int
    duration_ms: Annotated[int, Field(ge=0)]
    stt_engine: str = "google"
    language_code: str = "en-US"
    is_silence: bool = False
