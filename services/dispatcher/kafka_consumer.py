"""Dispatcher Kafka consumer — call.schedule → FreeSWITCH originate → call.initiated/failed."""

from __future__ import annotations

import asyncio
import os
import uuid

from services.dispatcher.dependencies import get_kafka_producer, get_vault
from services.dispatcher.esl_client import ESLPool
from shared.schemas.call_lifecycle import CallFailedEvent, CallFailureReason, CallInitiatedEvent
from shared.schemas.call_schedule import CallScheduleEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger

log = get_logger("dispatcher.consumer")

_TOPIC_SCHEDULE = "call.schedule"
_TOPIC_INITIATED = "call.initiated"
_TOPIC_FAILED = "call.failed"
_MAX_CONCURRENT = int(os.getenv("DISPATCHER_MAX_CONCURRENT", "100"))


class DispatcherConsumer:
    def __init__(self) -> None:
        self._producer = get_kafka_producer()
        self._dlq_producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="dispatcher-group",
            topics=[_TOPIC_SCHEDULE],
            dlq_producer=self._dlq_producer,
        )
        self._semaphore = asyncio.Semaphore(_MAX_CONCURRENT)
        # ESL pools keyed by cluster name — created lazily
        self._esl_pools: dict[str, ESLPool] = {}
        self._running = False

    async def run(self) -> None:
        self._running = True
        tasks: set[asyncio.Task[None]] = set()
        async for raw_msg in self._consumer.messages():
            if not self._running:
                break
            event = CallScheduleEvent.model_validate(raw_msg)
            task = asyncio.create_task(self._dispatch(event))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        await asyncio.gather(*tasks, return_exceptions=True)

    def stop(self) -> None:
        self._running = False
        self._consumer.stop()

    async def _dispatch(self, event: CallScheduleEvent) -> None:
        async with self._semaphore:
            pool = await self._get_esl_pool(event.cluster_mapping)
            vault = get_vault()
            try:
                phone = await vault.get_secret(
                    f"calls/tokens/{event.phone_number_token}", "e164"
                )
                caller_id = await vault.get_secret("calls/caller_ids/default", "number")
                cluster_ws = os.getenv(
                    f"CLUSTER_WS_{event.cluster_mapping.upper().replace('-', '_')}",
                    "ws://audio-bridge:8084",
                )
                esl = await pool.get()
                fs_uuid = await esl.originate_call(
                    call_session_id=event.call_session_id,
                    phone_number=phone,
                    caller_id=caller_id,
                    cluster_ws_url=cluster_ws,
                )
                initiated = CallInitiatedEvent(
                    trace_id=event.trace_id,
                    call_session_id=event.call_session_id,
                    batch_id=event.batch_id,
                    campaign_id=event.campaign_id,
                    customer_id=event.customer_id,
                    cluster_name=event.cluster_mapping,
                    freeswitch_uuid=fs_uuid,
                    ani=event.phone_number_token,
                    dnis=event.phone_number_token,
                    retry_count=event.retry_count,
                )
                await self._producer.produce(
                    topic=_TOPIC_INITIATED,
                    value=initiated,
                    key=event.call_session_id,
                )
                log.info(
                    "call_dispatched",
                    session_id=event.call_session_id,
                    fs_uuid=fs_uuid,
                )
            except Exception as exc:
                log.error(
                    "call_dispatch_failed",
                    session_id=event.call_session_id,
                    error=str(exc),
                )
                failed = CallFailedEvent(
                    trace_id=event.trace_id,
                    call_session_id=event.call_session_id,
                    batch_id=event.batch_id,
                    campaign_id=event.campaign_id,
                    customer_id=event.customer_id,
                    reason=CallFailureReason.FREESWITCH_ERROR,
                    retry_count=event.retry_count,
                    error_detail=str(exc)[:512],
                )
                await self._producer.produce(
                    topic=_TOPIC_FAILED,
                    value=failed,
                    key=event.call_session_id,
                )

    async def _get_esl_pool(self, cluster_name: str) -> ESLPool:
        if cluster_name not in self._esl_pools:
            host = os.getenv(f"ESL_HOST_{cluster_name.upper().replace('-', '_')}", "freeswitch")
            port = int(os.getenv("ESL_PORT", "8021"))
            password = os.getenv("ESL_PASSWORD", "ClueCon")
            pool = ESLPool(host=host, port=port, password=password, pool_size=20)
            await pool.connect_all()
            self._esl_pools[cluster_name] = pool
        return self._esl_pools[cluster_name]
