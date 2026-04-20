"""call.schedule topic schema."""

from __future__ import annotations

from enum import IntEnum
from typing import Annotated

from pydantic import Field, field_validator

from .base import BaseEvent


class CallPriority(IntEnum):
    LOW = 1
    NORMAL = 2
    HIGH = 3
    CRITICAL = 4


class CallScheduleEvent(BaseEvent):
    """Emitted by the Scheduler when a call is ready to be dispatched.

    Topic: call.schedule
    """

    batch_id: Annotated[str, Field(description="Campaign batch identifier")]
    priority: CallPriority = CallPriority.NORMAL
    retry_count: Annotated[int, Field(ge=0, le=5, description="Number of prior attempts")] = 0
    customer_id: Annotated[str, Field(description="Masked customer reference (no PII in logs)")]
    cluster_mapping: Annotated[
        str,
        Field(description="Target FreeSWITCH cluster name (e.g. 'fs-cluster-us-east-1')"),
    ]
    phone_number_token: Annotated[
        str,
        Field(
            description=(
                "Tokenized phone number. Resolve via Vault at dispatch time; "
                "never stored in Kafka message body."
            )
        ),
    ]
    scheduled_at_epoch_ms: Annotated[
        int,
        Field(description="Unix epoch ms of intended call start"),
    ]
    campaign_id: Annotated[str, Field(description="Parent campaign identifier")]
    max_attempts: Annotated[int, Field(ge=1, le=5)] = 3

    @field_validator("customer_id")
    @classmethod
    def customer_id_no_pii(cls, v: str) -> str:
        if len(v) > 64:
            raise ValueError("customer_id must be a token, not raw PII (max 64 chars)")
        return v
