"""Traffic Controller — monitors STT latency metrics, toggles fallback/degraded Redis flags."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.traffic_controller.monitor_loop import TrafficMonitorLoop
from shared.utils.logging import get_logger

log = get_logger("traffic_controller")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    monitor = TrafficMonitorLoop()
    task = asyncio.create_task(monitor.run(), name="traffic-monitor")
    log.info("traffic_controller_started")
    try:
        yield
    finally:
        monitor.stop()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="Traffic Controller", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8004")),
        workers=1,
        loop="uvloop",
    )
