"""Core scheduler loop — polls Postgres for due calls, emits to call.schedule topic."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from services.scheduler.dependencies import get_kafka_producer, get_session
from services.scheduler.models import CallStatus, ScheduledCall
from shared.schemas.call_schedule import CallPriority, CallScheduleEvent
from shared.utils.logging import get_logger

log = get_logger("scheduler.loop")

_TOPIC = "call.schedule"
_BATCH_SIZE = 500
_POLL_INTERVAL_S = 2.0


class SchedulerLoop:
    def __init__(self) -> None:
        self._running = False
        self._producer = get_kafka_producer()

    async def run(self) -> None:
        self._running = True
        log.info("scheduler_loop_started", batch_size=_BATCH_SIZE, poll_interval=_POLL_INTERVAL_S)
        while self._running:
            try:
                await self._tick()
            except Exception as exc:
                log.error("scheduler_loop_error", error=str(exc))
            await asyncio.sleep(_POLL_INTERVAL_S)

    def stop(self) -> None:
        self._running = False

    async def _tick(self) -> None:
        now = datetime.now(tz=timezone.utc)
        async with await get_session() as session:
            calls = await self._fetch_due_calls(session, now)
            if not calls:
                return

            log.info("scheduler_dispatching", count=len(calls))
            for call in calls:
                await self._emit_schedule_event(call)
                await self._mark_scheduled(session, call.id)

            await session.commit()
        await self._producer.flush()

    async def _fetch_due_calls(
        self, session: AsyncSession, now: datetime
    ) -> list[ScheduledCall]:
        result = await session.execute(
            select(ScheduledCall)
            .where(
                ScheduledCall.status == CallStatus.PENDING,
                ScheduledCall.scheduled_at <= now,
                ScheduledCall.retry_count < ScheduledCall.max_attempts,
            )
            .order_by(ScheduledCall.priority.desc(), ScheduledCall.scheduled_at.asc())
            .limit(_BATCH_SIZE)
            .with_for_update(skip_locked=True)
        )
        return list(result.scalars().all())

    async def _emit_schedule_event(self, call: ScheduledCall) -> None:
        event = CallScheduleEvent(
            trace_id=str(uuid.uuid4()),
            call_session_id=call.call_session_id,
            batch_id=call.batch_id,
            campaign_id=call.campaign_id,
            customer_id=call.customer_id,
            phone_number_token=call.phone_number_token,
            cluster_mapping=call.cluster_mapping,
            priority=CallPriority(call.priority),
            retry_count=call.retry_count,
            max_attempts=call.max_attempts,
            scheduled_at_epoch_ms=int(call.scheduled_at.timestamp() * 1000),
        )
        await self._producer.produce(
            topic=_TOPIC,
            value=event,
            key=call.call_session_id,
        )

    async def _mark_scheduled(self, session: AsyncSession, call_id: int) -> None:
        await session.execute(
            update(ScheduledCall)
            .where(ScheduledCall.id == call_id)
            .values(
                status=CallStatus.SCHEDULED,
                last_attempt_at=datetime.now(tz=timezone.utc),
            )
        )
