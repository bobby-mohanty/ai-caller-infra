"""RAG Service — Qdrant vector retrieval for contextual offer documents."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.rag.router import router
from services.rag.dependencies import get_rag_service
from shared.utils.logging import get_logger

log = get_logger("rag")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    rag = get_rag_service()
    await rag.connect()
    log.info("rag_service_started")
    try:
        yield
    finally:
        await rag.disconnect()


app = FastAPI(title="RAG Service", version="1.0.0", lifespan=lifespan)
app.include_router(router, prefix="/v1/rag")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8008")),
        workers=1,
        loop="uvloop",
    )
