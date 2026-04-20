"""call.audio.stream.in and call.audio.stream.out schemas."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import Field, field_validator

from .base import BaseEvent

# Maximum safe chunk size: 500 ms @ 16kHz 16-bit mono = 16000 bytes
_MAX_CHUNK_BYTES = 16_000


class AudioEncoding(StrEnum):
    LINEAR16 = "LINEAR16"
    MULAW = "MULAW"
    FLAC = "FLAC"
    OGG_OPUS = "OGG_OPUS"


class AudioStreamInEvent(BaseEvent):
    """Raw audio chunk received from FreeSWITCH (caller audio).

    Topic: call.audio.stream.in
    Chunks are 300–500 ms of audio, base64-encoded for JSON transport.
    Binary transport should use Kafka's bytes serialiser directly.
    """

    chunk_index: Annotated[int, Field(ge=0, description="Monotonically increasing chunk sequence")]
    audio_bytes_b64: Annotated[
        str,
        Field(description="Base64-encoded raw audio payload"),
    ]
    encoding: AudioEncoding = AudioEncoding.LINEAR16
    sample_rate_hz: Annotated[int, Field(ge=8000, le=48000)] = 16_000
    channels: Annotated[int, Field(ge=1, le=2)] = 1
    is_final: bool = False

    @field_validator("audio_bytes_b64")
    @classmethod
    def check_payload_size(cls, v: str) -> str:
        # base64 overhead ~= 4/3 raw bytes
        estimated_raw = len(v) * 3 // 4
        if estimated_raw > _MAX_CHUNK_BYTES:
            raise ValueError(
                f"Audio chunk too large: ~{estimated_raw} bytes (max {_MAX_CHUNK_BYTES})"
            )
        return v


class AudioStreamOutEvent(BaseEvent):
    """Synthesised audio chunk to be played back to the caller.

    Topic: call.audio.stream.out
    """

    chunk_index: Annotated[int, Field(ge=0)]
    audio_bytes_b64: str
    encoding: AudioEncoding = AudioEncoding.LINEAR16
    sample_rate_hz: Annotated[int, Field(ge=8000, le=48000)] = 8_000
    channels: Annotated[int, Field(ge=1, le=2)] = 1
    is_final: bool = False
    source_tts_engine: Annotated[
        str,
        Field(description="'google' | 'coqui' — for observability"),
    ] = "google"
