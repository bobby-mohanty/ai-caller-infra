"""Admission Controller REST endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel

from services.admission_controller.dependencies import get_admission_store
from services.admission_controller.token_bucket import AdmissionStore

router = APIRouter()


class AcquireRequest(BaseModel):
    session_id: str
    cluster_name: str


class ReleaseRequest(BaseModel):
    session_id: str
    cluster_name: str


@router.post("/acquire")
async def acquire_slot(
    req: AcquireRequest,
    store: AdmissionStore = Depends(get_admission_store),
) -> dict[str, bool]:
    allowed = await store.try_acquire(req.cluster_name)
    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Admission denied: system at capacity",
        )
    return {"allowed": True}


@router.post("/release")
async def release_slot(
    req: ReleaseRequest,
    store: AdmissionStore = Depends(get_admission_store),
) -> dict[str, str]:
    await store.release(req.cluster_name)
    return {"status": "released"}


@router.get("/status")
async def get_status(
    store: AdmissionStore = Depends(get_admission_store),
) -> dict[str, Any]:
    return await store.current_active()
