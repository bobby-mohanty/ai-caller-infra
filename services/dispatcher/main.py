"""Dispatcher Service — consumes call.schedule, originates outbound calls via FreeSWITCH ESL."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.dispatcher.kafka_consumer import DispatcherConsumer
from shared.utils.logging import get_logger

log = get_logger("dispatcher")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    consumer = DispatcherConsumer()
    task = asyncio.create_task(consumer.run(), name="dispatcher-consumer")
    log.info("dispatcher_started")
    try:
        yield
    finally:
        consumer.stop()
        await asyncio.gather(task, return_exceptions=True)
        log.info("dispatcher_stopped")


app = FastAPI(title="Dispatcher Service", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8002")),
        workers=1,
        loop="uvloop",
    )
