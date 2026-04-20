"""Whisper STT client — calls a local vLLM/TGI server via HTTP (GPU-accelerated)."""

from __future__ import annotations

import base64
import io
import os
import time
from typing import NamedTuple

import httpx

from shared.utils.logging import get_logger

log = get_logger("stt.whisper")

_WHISPER_BASE_URL = os.getenv("WHISPER_BASE_URL", "http://whisper-service:8000")
_TIMEOUT_S = 10.0


class STTResult(NamedTuple):
    text: str
    confidence: float
    is_final: bool
    latency_ms: int


class WhisperSTTClient:
    """Calls the locally-hosted Whisper transcription API.

    The server is expected to expose POST /transcribe accepting:
      { "audio_b64": "<base64 LINEAR16 audio>", "sample_rate": 16000 }
    and returning:
      { "text": "...", "segments": [...] }
    """

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=_WHISPER_BASE_URL,
            timeout=_TIMEOUT_S,
        )

    async def transcribe_chunk(
        self, audio_bytes: bytes, sample_rate: int = 16_000
    ) -> STTResult:
        """Transcribe a complete audio buffer (not streaming)."""
        t_start = time.monotonic()
        payload = {
            "audio_b64": base64.b64encode(audio_bytes).decode(),
            "sample_rate": sample_rate,
            "language": "en",
            "task": "transcribe",
        }
        try:
            resp = await self._client.post("/transcribe", json=payload)
            resp.raise_for_status()
            data = resp.json()
            latency = int((time.monotonic() - t_start) * 1000)
            return STTResult(
                text=data.get("text", "").strip(),
                confidence=data.get("avg_logprob", 0.0),
                is_final=True,
                latency_ms=latency,
            )
        except Exception as exc:
            log.error("whisper_stt_error", error=str(exc))
            raise

    async def aclose(self) -> None:
        await self._client.aclose()
