"""Redis-backed conversation session state store."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
from redis.asyncio import Redis

from shared.schemas.intent import IntentEnum
from shared.utils.logging import get_logger

log = get_logger("conversation_state.store")

_KEY_PREFIX = "session"
_STT_FLAG_KEY = "global:stt_fallback_active"
_DEGRADED_FLAG_KEY = "global:degraded_mode_active"


def _session_key(session_id: str) -> str:
    return f"{_KEY_PREFIX}:{session_id}"


class SessionState:
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    @classmethod
    def new(cls, session_id: str, customer_id: str, campaign_id: str) -> "SessionState":
        return cls({
            "session_id": session_id,
            "customer_id": customer_id,
            "campaign_id": campaign_id,
            "transcript_buffer": [],
            "last_intent": IntentEnum.UNKNOWN,
            "conversation_turn": 0,
            "conversation_stage": "intro",
            "freeswitch_uuid": None,
            "stt_engine": "google",
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
        })

    @property
    def session_id(self) -> str:
        return self._data["session_id"]

    @property
    def last_intent(self) -> str:
        return self._data.get("last_intent", IntentEnum.UNKNOWN)

    @property
    def conversation_turn(self) -> int:
        return int(self._data.get("conversation_turn", 0))

    @property
    def conversation_stage(self) -> str:
        return self._data.get("conversation_stage", "intro")

    @property
    def transcript_buffer(self) -> list[str]:
        return self._data.get("transcript_buffer", [])

    def update(self, **kwargs: Any) -> None:
        self._data.update(kwargs)
        self._data["updated_at"] = datetime.now(tz=timezone.utc).isoformat()

    def append_transcript(self, text: str) -> None:
        buf: list[str] = self._data.setdefault("transcript_buffer", [])
        buf.append(text)
        # Keep last 20 utterances to bound memory
        if len(buf) > 20:
            self._data["transcript_buffer"] = buf[-20:]
        self._data["updated_at"] = datetime.now(tz=timezone.utc).isoformat()

    def to_dict(self) -> dict[str, Any]:
        return dict(self._data)


class ConversationStateStore:
    def __init__(self, redis_url: str, ttl_seconds: int = 3600) -> None:
        self._url = redis_url
        self._ttl = ttl_seconds
        self._redis: Redis | None = None  # type: ignore[type-arg]

    async def connect(self) -> None:
        self._redis = await aioredis.from_url(
            self._url,
            encoding="utf-8",
            decode_responses=True,
            max_connections=200,
        )
        log.info("redis_connected", url=self._url)

    async def disconnect(self) -> None:
        if self._redis:
            await self._redis.aclose()

    def _r(self) -> Redis:  # type: ignore[type-arg]
        assert self._redis is not None, "Store not connected"
        return self._redis

    async def create_session(
        self, session_id: str, customer_id: str, campaign_id: str
    ) -> SessionState:
        state = SessionState.new(session_id, customer_id, campaign_id)
        await self._r().setex(
            _session_key(session_id),
            self._ttl,
            json.dumps(state.to_dict()),
        )
        log.info("session_created", session_id=session_id)
        return state

    async def get_session(self, session_id: str) -> SessionState | None:
        raw = await self._r().get(_session_key(session_id))
        if raw is None:
            return None
        return SessionState(json.loads(raw))

    async def update_session(self, state: SessionState) -> None:
        await self._r().setex(
            _session_key(state.session_id),
            self._ttl,
            json.dumps(state.to_dict()),
        )

    async def delete_session(self, session_id: str) -> None:
        await self._r().delete(_session_key(session_id))
        log.info("session_deleted", session_id=session_id)

    async def set_stt_fallback(self, active: bool) -> None:
        await self._r().set(_STT_FLAG_KEY, "1" if active else "0")
        log.warn("stt_fallback_flag_changed", active=active)

    async def is_stt_fallback_active(self) -> bool:
        val = await self._r().get(_STT_FLAG_KEY)
        return val == "1"

    async def set_degraded_mode(self, active: bool) -> None:
        await self._r().set(_DEGRADED_FLAG_KEY, "1" if active else "0")
        log.warn("degraded_mode_flag_changed", active=active)

    async def is_degraded_mode_active(self) -> bool:
        val = await self._r().get(_DEGRADED_FLAG_KEY)
        return val == "1"

    async def acquire_call_slot(self, slot_key: str, max_calls: int) -> bool:
        """Redis semaphore — returns True if a slot was acquired."""
        pipe = self._r().pipeline()
        pipe.incr(slot_key)
        pipe.expire(slot_key, 3600)
        results = await pipe.execute()
        current: int = results[0]
        if current > max_calls:
            await self._r().decr(slot_key)
            return False
        return True

    async def release_call_slot(self, slot_key: str) -> None:
        await self._r().decr(slot_key)
