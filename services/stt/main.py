"""STT Service — consumes call.audio.stream.in, emits partial/final transcriptions."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.stt.kafka_consumer import STTConsumer
from shared.utils.logging import get_logger

log = get_logger("stt")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    worker_count = int(os.getenv("STT_WORKER_COUNT", "4"))
    consumers = [STTConsumer(worker_id=i) for i in range(worker_count)]
    tasks = [asyncio.create_task(c.run(), name=f"stt-consumer-{i}") for i, c in enumerate(consumers)]
    log.info("stt_service_started", workers=worker_count)
    try:
        yield
    finally:
        for c in consumers:
            c.stop()
        await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="STT Service", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8006")),
        workers=1,
        loop="uvloop",
    )
