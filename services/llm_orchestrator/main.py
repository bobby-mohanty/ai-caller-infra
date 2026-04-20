"""LLM Orchestrator Service — call.intent → call.llm.request → call.llm.response."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.llm_orchestrator.kafka_consumer import LLMOrchestratorConsumer
from shared.utils.logging import get_logger

log = get_logger("llm_orchestrator")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    consumer = LLMOrchestratorConsumer()
    task = asyncio.create_task(consumer.run(), name="llm-orchestrator-consumer")
    log.info("llm_orchestrator_started")
    try:
        yield
    finally:
        consumer.stop()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="LLM Orchestrator Service", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8009")),
        workers=1,
        loop="uvloop",
    )
