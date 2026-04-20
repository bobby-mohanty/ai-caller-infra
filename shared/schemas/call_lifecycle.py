"""call.initiated and call.failed topic schemas."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import Field

from .base import BaseEvent


class CallDirection(StrEnum):
    OUTBOUND = "outbound"
    INBOUND = "inbound"


class CallFailureReason(StrEnum):
    NO_ANSWER = "no_answer"
    BUSY = "busy"
    REJECTED = "rejected"
    NETWORK_ERROR = "network_error"
    FREESWITCH_ERROR = "freeswitch_error"
    ADMISSION_DENIED = "admission_denied"
    TIMEOUT = "timeout"
    UNKNOWN = "unknown"


class CallInitiatedEvent(BaseEvent):
    """Emitted by the Dispatcher once FreeSWITCH confirms call leg creation.

    Topic: call.initiated
    """

    batch_id: str
    campaign_id: str
    customer_id: str
    cluster_name: Annotated[str, Field(description="FreeSWITCH cluster that owns this leg")]
    freeswitch_uuid: Annotated[str, Field(description="FreeSWITCH channel UUID")]
    direction: CallDirection = CallDirection.OUTBOUND
    ani: Annotated[
        str,
        Field(description="Caller-ID number token (not raw E.164)"),
    ]
    dnis: Annotated[
        str,
        Field(description="Destination number token"),
    ]
    retry_count: Annotated[int, Field(ge=0)] = 0


class CallFailedEvent(BaseEvent):
    """Emitted when a call cannot be established or terminates abnormally.

    Topic: call.failed
    """

    batch_id: str
    campaign_id: str
    customer_id: str
    reason: CallFailureReason
    retry_count: Annotated[int, Field(ge=0)] = 0
    error_detail: Annotated[str, Field(max_length=512)] = ""
    freeswitch_uuid: str | None = None
