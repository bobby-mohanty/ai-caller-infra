"""Admission Controller — Redis token-bucket semaphore guarding concurrent call slots."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI

from services.admission_controller.router import router
from services.admission_controller.dependencies import get_admission_store
from shared.utils.logging import get_logger

log = get_logger("admission_controller")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    store = get_admission_store()
    await store.connect()
    log.info("admission_controller_started")
    try:
        yield
    finally:
        await store.disconnect()


app = FastAPI(title="Admission Controller", version="1.0.0", lifespan=lifespan)
app.include_router(router, prefix="/v1/admission")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8005")),
        workers=1,
        loop="uvloop",
    )
