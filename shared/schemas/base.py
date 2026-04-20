"""Base schema with mandatory tracing fields for every Kafka event."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Annotated

from pydantic import BaseModel, Field


def _utc_now() -> datetime:
    return datetime.now(tz=timezone.utc)


def _new_trace_id() -> str:
    return str(uuid.uuid4())


TraceId = Annotated[str, Field(description="Distributed trace identifier (UUID4)")]
CallSessionId = Annotated[str, Field(description="Unique call session identifier (UUID4)")]


class BaseEvent(BaseModel):
    """All Kafka events must inherit from this model."""

    trace_id: TraceId = Field(default_factory=_new_trace_id)
    call_session_id: CallSessionId
    timestamp: datetime = Field(default_factory=_utc_now)

    model_config = {
        "populate_by_name": True,
        "use_enum_values": True,
        "json_encoders": {datetime: lambda v: v.isoformat()},
    }
