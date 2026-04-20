"""REST endpoints for inter-service session state access."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field

from services.conversation_state.dependencies import get_state_store
from services.conversation_state.state_store import ConversationStateStore

router = APIRouter()


class CreateSessionRequest(BaseModel):
    session_id: str
    customer_id: str
    campaign_id: str


class UpdateSessionRequest(BaseModel):
    fields: dict[str, Any] = Field(default_factory=dict)
    append_transcript: str | None = None


class FlagRequest(BaseModel):
    active: bool


@router.post("/sessions", status_code=status.HTTP_201_CREATED)
async def create_session(
    req: CreateSessionRequest,
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, Any]:
    state = await store.create_session(req.session_id, req.customer_id, req.campaign_id)
    return state.to_dict()


@router.get("/sessions/{session_id}")
async def get_session(
    session_id: str,
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, Any]:
    state = await store.get_session(session_id)
    if state is None:
        raise HTTPException(status_code=404, detail="Session not found")
    return state.to_dict()


@router.patch("/sessions/{session_id}")
async def update_session(
    session_id: str,
    req: UpdateSessionRequest,
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, Any]:
    state = await store.get_session(session_id)
    if state is None:
        raise HTTPException(status_code=404, detail="Session not found")
    if req.fields:
        state.update(**req.fields)
    if req.append_transcript:
        state.append_transcript(req.append_transcript)
    await store.update_session(state)
    return state.to_dict()


@router.delete("/sessions/{session_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_session(
    session_id: str,
    store: ConversationStateStore = Depends(get_state_store),
) -> None:
    await store.delete_session(session_id)


@router.post("/flags/stt-fallback")
async def set_stt_fallback(
    req: FlagRequest,
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, bool]:
    await store.set_stt_fallback(req.active)
    return {"active": req.active}


@router.get("/flags/stt-fallback")
async def get_stt_fallback(
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, bool]:
    return {"active": await store.is_stt_fallback_active()}


@router.post("/flags/degraded-mode")
async def set_degraded_mode(
    req: FlagRequest,
    store: ConversationStateStore = Depends(get_state_store),
) -> dict[str, bool]:
    await store.set_degraded_mode(req.active)
    return {"active": req.active}
