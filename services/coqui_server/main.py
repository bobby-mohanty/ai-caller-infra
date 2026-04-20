"""Coqui TTS inference server — GPU-accelerated, exposes GET /api/tts.

Compatible with the TTS service's CoquiTTSClient which calls GET /api/tts?text=...
Uses TTS library (coqui-ai/TTS) with VITS model for near-real-time synthesis.
"""

from __future__ import annotations

import asyncio
import io
import os
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI, Query
from fastapi.responses import Response

from shared.utils.logging import get_logger

log = get_logger("coqui_server")

_MODEL_NAME = os.getenv("TTS_MODEL", "tts_models/en/ljspeech/vits")
_USE_CUDA = os.getenv("DEVICE", "cuda") == "cuda"
_SAMPLE_RATE = 22_050


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.tts = await asyncio.to_thread(_load_model)
    log.info("coqui_model_loaded", model=_MODEL_NAME, cuda=_USE_CUDA)
    yield
    del app.state.tts


def _load_model():
    from TTS.api import TTS  # type: ignore[import]
    return TTS(model_name=_MODEL_NAME, gpu=_USE_CUDA)


app = FastAPI(title="Coqui TTS Server", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/tts")
async def synthesize(
    text: str = Query(..., max_length=4096, description="Text to synthesise"),
) -> Response:
    """Synthesise text and return WAV audio bytes.

    Compatible with Coqui TTS HTTP server API so the existing CoquiTTSClient
    requires no changes.
    """
    if not text.strip():
        return Response(content=b"", media_type="audio/wav")

    t_start = time.monotonic()

    wav_bytes = await asyncio.to_thread(_synthesize, app.state.tts, text)
    latency_ms = int((time.monotonic() - t_start) * 1000)

    log.info(
        "coqui_synthesized",
        chars=len(text),
        latency_ms=latency_ms,
        bytes=len(wav_bytes),
    )

    return Response(content=wav_bytes, media_type="audio/wav")


def _synthesize(tts_model, text: str) -> bytes:
    import soundfile as sf  # type: ignore[import]
    import numpy as np

    wav: list[float] = tts_model.tts(text=text)
    wav_array = np.array(wav, dtype=np.float32)

    buf = io.BytesIO()
    sf.write(buf, wav_array, _SAMPLE_RATE, format="WAV", subtype="PCM_16")
    buf.seek(0)
    return buf.read()


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "5002")),
        workers=1,
        loop="uvloop",
    )
