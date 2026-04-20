"""Dependency injection for Conversation State service."""

from __future__ import annotations

import os
from functools import lru_cache

from services.conversation_state.state_store import ConversationStateStore


@lru_cache
def get_state_store() -> ConversationStateStore:
    return ConversationStateStore(
        redis_url=os.environ["REDIS_URL"],
        ttl_seconds=int(os.getenv("SESSION_TTL_S", "3600")),
    )
