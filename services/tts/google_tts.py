"""Google Cloud Text-to-Speech client with streaming output."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

from google.cloud import texttospeech_v1 as tts
from google.cloud.texttospeech_v1.types import (
    AudioConfig,
    AudioEncoding,
    SsmlVoiceGender,
    SynthesisInput,
    VoiceSelectionParams,
)

from shared.utils.logging import get_logger

log = get_logger("tts.google")

_CHUNK_SIZE = 4096  # bytes per audio chunk emitted to Kafka


class GoogleTTSClient:
    def __init__(
        self,
        voice_name: str = "en-US-Neural2-D",
        language_code: str = "en-US",
        sample_rate_hz: int = 8_000,
    ) -> None:
        self._client = tts.TextToSpeechAsyncClient()
        self._voice = VoiceSelectionParams(
            name=voice_name,
            language_code=language_code,
        )
        self._audio_config = AudioConfig(
            audio_encoding=AudioEncoding.LINEAR16,
            sample_rate_hertz=sample_rate_hz,
            speaking_rate=1.05,
            pitch=0.0,
        )
        self._sample_rate = sample_rate_hz

    async def synthesize(self, text: str) -> tuple[bytes, int]:
        """Returns (raw_audio_bytes, latency_ms). Full response, not streaming."""
        t_start = time.monotonic()
        response = await self._client.synthesize_speech(
            input=SynthesisInput(text=text),
            voice=self._voice,
            audio_config=self._audio_config,
        )
        latency = int((time.monotonic() - t_start) * 1000)
        return response.audio_content, latency

    async def synthesize_chunked(self, text: str) -> AsyncIterator[tuple[bytes, int]]:
        """Yield (chunk_bytes, chunk_index) for streaming to FreeSWITCH."""
        audio, _ = await self.synthesize(text)
        for i, offset in enumerate(range(0, len(audio), _CHUNK_SIZE)):
            yield audio[offset: offset + _CHUNK_SIZE], i
