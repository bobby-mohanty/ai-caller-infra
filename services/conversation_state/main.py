"""Conversation State Service — Redis-backed session store with gRPC-like REST interface."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.conversation_state.dependencies import get_state_store
from services.conversation_state.router import router
from shared.utils.logging import get_logger

log = get_logger("conversation_state")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    store = get_state_store()
    await store.connect()
    log.info("conversation_state_started")
    try:
        yield
    finally:
        await store.disconnect()
        log.info("conversation_state_stopped")


app = FastAPI(title="Conversation State Service", version="1.0.0", lifespan=lifespan)
app.include_router(router, prefix="/v1/state")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8003")),
        workers=1,
        loop="uvloop",
    )
