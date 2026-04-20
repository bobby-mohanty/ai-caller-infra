"""call.tts.output schema."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field

from .base import BaseEvent


class TTSOutputEvent(BaseEvent):
    """Synthesised audio is ready to stream to FreeSWITCH.

    Topic: call.tts.output
    """

    text_input: Annotated[str, Field(max_length=4096, description="Text that was synthesised")]
    audio_bytes_b64: Annotated[
        str,
        Field(description="Base64-encoded audio; empty when streaming mode is used"),
    ] = ""
    is_streaming: Annotated[
        bool,
        Field(
            description=(
                "True = audio chunks follow on call.audio.stream.out; "
                "False = full payload in this event"
            )
        ),
    ] = True
    tts_engine: Annotated[str, Field(description="'google' | 'coqui'")] = "google"
    voice_name: str = "en-US-Neural2-D"
    sample_rate_hz: int = 8_000
    duration_ms: Annotated[int, Field(ge=0)] = 0
    latency_ms: Annotated[int, Field(ge=0)] = 0
    is_fallback: bool = False
