"""Whisper STT inference server — GPU-accelerated, OpenAI-Whisper compatible API.

Exposes POST /transcribe for the STT service whisper fallback client.
Uses faster-whisper (CTranslate2 backend) for ~4x speed vs. original Whisper.
"""

from __future__ import annotations

import asyncio
import base64
import io
import os
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import numpy as np
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from shared.utils.logging import get_logger

log = get_logger("whisper_server")

_MODEL_SIZE = os.getenv("MODEL_SIZE", "medium")
_DEVICE = os.getenv("DEVICE", "cuda")
_COMPUTE_TYPE = os.getenv("COMPUTE_TYPE", "float16")  # int8 for memory-constrained
_SAMPLE_RATE = 16_000


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.model = await asyncio.to_thread(_load_model)
    log.info("whisper_model_loaded", size=_MODEL_SIZE, device=_DEVICE)
    yield
    del app.state.model


def _load_model():
    from faster_whisper import WhisperModel  # type: ignore[import]
    return WhisperModel(
        _MODEL_SIZE,
        device=_DEVICE,
        compute_type=_COMPUTE_TYPE,
        num_workers=2,
        cpu_threads=4,
    )


app = FastAPI(title="Whisper STT Server", version="1.0.0", lifespan=lifespan)


class TranscribeRequest(BaseModel):
    audio_b64: str = Field(description="Base64-encoded LINEAR16 PCM audio")
    sample_rate: int = Field(default=16_000, ge=8000, le=48000)
    language: str = Field(default="en")
    task: str = Field(default="transcribe", pattern="^(transcribe|translate)$")


class TranscribeResponse(BaseModel):
    text: str
    language: str
    duration_s: float
    segments: list[dict[str, Any]]
    avg_logprob: float
    latency_ms: int


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/transcribe", response_model=TranscribeResponse)
async def transcribe(req: TranscribeRequest) -> TranscribeResponse:
    t_start = time.monotonic()

    try:
        raw_audio = base64.b64decode(req.audio_b64)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 audio")

    # Convert raw LINEAR16 bytes → float32 numpy array normalised to [-1, 1]
    audio_int16 = np.frombuffer(raw_audio, dtype=np.int16)
    audio_float32 = audio_int16.astype(np.float32) / 32768.0

    # Resample if needed (faster-whisper expects 16kHz)
    if req.sample_rate != _SAMPLE_RATE:
        audio_float32 = await asyncio.to_thread(
            _resample, audio_float32, req.sample_rate, _SAMPLE_RATE
        )

    model = app.state.model
    result_text, segments, avg_logprob = await asyncio.to_thread(
        _run_inference, model, audio_float32, req.language, req.task
    )

    latency_ms = int((time.monotonic() - t_start) * 1000)
    duration_s = len(audio_float32) / _SAMPLE_RATE

    log.info(
        "whisper_transcribed",
        latency_ms=latency_ms,
        duration_s=round(duration_s, 2),
        language=req.language,
        chars=len(result_text),
    )

    return TranscribeResponse(
        text=result_text,
        language=req.language,
        duration_s=duration_s,
        segments=segments,
        avg_logprob=avg_logprob,
        latency_ms=latency_ms,
    )


def _run_inference(
    model: Any,
    audio: np.ndarray,
    language: str,
    task: str,
) -> tuple[str, list[dict[str, Any]], float]:
    segments_iter, info = model.transcribe(
        audio,
        language=language,
        task=task,
        beam_size=5,
        vad_filter=True,
        vad_parameters={"min_silence_duration_ms": 300},
        word_timestamps=False,
    )
    segments: list[dict[str, Any]] = []
    full_text_parts: list[str] = []
    total_logprob = 0.0

    for seg in segments_iter:
        segments.append({
            "start": seg.start,
            "end": seg.end,
            "text": seg.text.strip(),
            "avg_logprob": seg.avg_logprob,
        })
        full_text_parts.append(seg.text)
        total_logprob += seg.avg_logprob

    full_text = " ".join(full_text_parts).strip()
    avg_logprob = total_logprob / max(len(segments), 1)
    return full_text, segments, avg_logprob


def _resample(audio: np.ndarray, orig_sr: int, target_sr: int) -> np.ndarray:
    import librosa  # type: ignore[import]
    return librosa.resample(audio, orig_sr=orig_sr, target_sr=target_sr)


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        workers=1,
        loop="uvloop",
    )
