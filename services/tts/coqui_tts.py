"""Coqui TTS fallback — calls locally-hosted Coqui TTS server."""

from __future__ import annotations

import os
import time
from collections.abc import AsyncIterator

import httpx

from shared.utils.logging import get_logger

log = get_logger("tts.coqui")

_COQUI_BASE_URL = os.getenv("COQUI_TTS_URL", "http://coqui-tts:5002")
_TIMEOUT_S = 10.0
_CHUNK_SIZE = 4096


class CoquiTTSClient:
    """Calls the Coqui TTS HTTP server (coqui-ai/TTS)."""

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=_COQUI_BASE_URL,
            timeout=_TIMEOUT_S,
        )

    async def synthesize(self, text: str) -> tuple[bytes, int]:
        """Returns (wav_bytes, latency_ms)."""
        t_start = time.monotonic()
        resp = await self._client.get(
            "/api/tts",
            params={"text": text},
            headers={"Accept": "audio/wav"},
        )
        resp.raise_for_status()
        latency = int((time.monotonic() - t_start) * 1000)
        return resp.content, latency

    async def synthesize_chunked(self, text: str) -> AsyncIterator[tuple[bytes, int]]:
        audio, _ = await self.synthesize(text)
        for i, offset in enumerate(range(0, len(audio), _CHUNK_SIZE)):
            yield audio[offset: offset + _CHUNK_SIZE], i

    async def aclose(self) -> None:
        await self._client.aclose()
