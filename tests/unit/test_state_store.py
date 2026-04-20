"""Unit tests for the Redis-backed conversation state store."""

from __future__ import annotations

import json
import pytest
import pytest_asyncio

from services.conversation_state.state_store import ConversationStateStore
from shared.schemas.intent import IntentEnum


@pytest_asyncio.fixture
async def store(fake_redis):
    s = ConversationStateStore(redis_url="redis://localhost", ttl_seconds=3600)
    s._redis = fake_redis
    return s


@pytest.mark.asyncio
async def test_create_and_get_session(store, session_id):
    state = await store.create_session(session_id, "cust-001", "camp-001")
    assert state.session_id == session_id
    assert state.conversation_stage == "intro"

    fetched = await store.get_session(session_id)
    assert fetched is not None
    assert fetched.session_id == session_id


@pytest.mark.asyncio
async def test_get_missing_session_returns_none(store):
    result = await store.get_session("does-not-exist")
    assert result is None


@pytest.mark.asyncio
async def test_update_session(store, session_id):
    await store.create_session(session_id, "cust-001", "camp-001")
    state = await store.get_session(session_id)
    state.update(conversation_stage="offer", last_intent=IntentEnum.QUESTION)
    await store.update_session(state)

    updated = await store.get_session(session_id)
    assert updated.conversation_stage == "offer"
    assert updated.last_intent == IntentEnum.QUESTION


@pytest.mark.asyncio
async def test_append_transcript_bounded(store, session_id):
    await store.create_session(session_id, "cust", "camp")
    state = await store.get_session(session_id)
    for i in range(25):
        state.append_transcript(f"utterance {i}")
    await store.update_session(state)

    refreshed = await store.get_session(session_id)
    assert len(refreshed.transcript_buffer) == 20


@pytest.mark.asyncio
async def test_stt_fallback_flag(store):
    assert await store.is_stt_fallback_active() is False
    await store.set_stt_fallback(True)
    assert await store.is_stt_fallback_active() is True
    await store.set_stt_fallback(False)
    assert await store.is_stt_fallback_active() is False


@pytest.mark.asyncio
async def test_delete_session(store, session_id):
    await store.create_session(session_id, "cust", "camp")
    await store.delete_session(session_id)
    assert await store.get_session(session_id) is None
