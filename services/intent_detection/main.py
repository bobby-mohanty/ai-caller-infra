"""Intent Detection Service — transcription.final → call.intent."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.intent_detection.kafka_consumer import IntentConsumer
from shared.utils.logging import get_logger

log = get_logger("intent_detection")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    consumer = IntentConsumer()
    task = asyncio.create_task(consumer.run(), name="intent-consumer")
    log.info("intent_detection_started")
    try:
        yield
    finally:
        consumer.stop()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="Intent Detection Service", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8007")),
        workers=1,
        loop="uvloop",
    )
