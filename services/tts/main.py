"""TTS Service — call.tts.output → synthesise → call.audio.stream.out."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.tts.kafka_consumer import TTSConsumer
from shared.utils.logging import get_logger

log = get_logger("tts")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    workers = int(os.getenv("TTS_WORKER_COUNT", "4"))
    consumers = [TTSConsumer(worker_id=i) for i in range(workers)]
    tasks = [asyncio.create_task(c.run(), name=f"tts-{i}") for i, c in enumerate(consumers)]
    log.info("tts_service_started", workers=workers)
    try:
        yield
    finally:
        for c in consumers:
            c.stop()
        await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="TTS Service", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8010")),
        workers=1,
        loop="uvloop",
    )
