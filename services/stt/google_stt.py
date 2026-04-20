"""Google Cloud Speech-to-Text streaming client."""

from __future__ import annotations

import asyncio
import base64
import time
from collections.abc import AsyncIterator
from typing import NamedTuple

from google.cloud.speech_v1 import (
    RecognitionConfig,
    SpeechAsyncClient,
    StreamingRecognitionConfig,
    StreamingRecognizeRequest,
)
from google.cloud.speech_v1.types import StreamingRecognizeResponse

from shared.utils.logging import get_logger

log = get_logger("stt.google")


class STTResult(NamedTuple):
    text: str
    confidence: float
    is_final: bool
    latency_ms: int


class GoogleSTTClient:
    """Streaming Speech-to-Text using gRPC bidirectional streaming."""

    def __init__(self, sample_rate_hz: int = 16_000, language_code: str = "en-US") -> None:
        self._client = SpeechAsyncClient()
        self._sample_rate = sample_rate_hz
        self._language = language_code
        self._config = StreamingRecognitionConfig(
            config=RecognitionConfig(
                encoding=RecognitionConfig.AudioEncoding.LINEAR16,
                sample_rate_hertz=sample_rate_hz,
                language_code=language_code,
                enable_word_time_offsets=True,
                enable_automatic_punctuation=True,
                model="phone_call",
                use_enhanced=True,
            ),
            interim_results=True,
            single_utterance=False,
        )

    async def transcribe_stream(
        self, audio_chunks: AsyncIterator[bytes]
    ) -> AsyncIterator[STTResult]:
        """Yield STTResult for each recognition event from the Google API."""
        t_start = time.monotonic()

        async def _request_generator() -> AsyncIterator[StreamingRecognizeRequest]:
            yield StreamingRecognizeRequest(streaming_config=self._config)
            async for chunk in audio_chunks:
                yield StreamingRecognizeRequest(audio_content=chunk)

        try:
            async for response in await self._client.streaming_recognize(
                requests=_request_generator()
            ):
                response: StreamingRecognizeResponse
                for result in response.results:
                    if not result.alternatives:
                        continue
                    alt = result.alternatives[0]
                    latency = int((time.monotonic() - t_start) * 1000)
                    yield STTResult(
                        text=alt.transcript,
                        confidence=alt.confidence or 0.0,
                        is_final=result.is_final,
                        latency_ms=latency,
                    )
        except Exception as exc:
            log.error("google_stt_error", error=str(exc))
            raise
