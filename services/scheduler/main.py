"""Scheduler Service — reads due calls from Postgres and emits call.schedule events."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.scheduler.scheduler_loop import SchedulerLoop
from shared.utils.logging import get_logger

log = get_logger("scheduler")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    loop = SchedulerLoop()
    task = asyncio.create_task(loop.run(), name="scheduler-loop")
    log.info("scheduler_started")
    try:
        yield
    finally:
        loop.stop()
        await asyncio.gather(task, return_exceptions=True)
        log.info("scheduler_stopped")


app = FastAPI(title="Scheduler Service", version="1.0.0", lifespan=lifespan)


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
        port=int(os.getenv("PORT", "8001")),
        workers=1,
        loop="uvloop",
    )
