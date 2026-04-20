"""Intent Detection Kafka consumer."""

from __future__ import annotations

import asyncio
import os

from services.intent_detection.classifier import classify_intent
from shared.schemas.intent import CallIntentEvent
from shared.schemas.transcription import TranscriptionFinalEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger

log = get_logger("intent.consumer")

_TOPIC_FINAL = "call.transcription.final"
_TOPIC_INTENT = "call.intent"


class IntentConsumer:
    def __init__(self) -> None:
        self._producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._dlq_producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="intent-group",
            topics=[_TOPIC_FINAL],
            dlq_producer=self._dlq_producer,
        )
        self._running = False

    async def run(self) -> None:
        self._running = True
        async for raw_msg in self._consumer.messages():
            if not self._running:
                break
            event = TranscriptionFinalEvent.model_validate(raw_msg)
            asyncio.create_task(self._classify(event))

    def stop(self) -> None:
        self._running = False
        self._consumer.stop()

    async def _classify(self, event: TranscriptionFinalEvent) -> None:
        if event.is_silence:
            return

        result = await classify_intent(event.text)
        intent_event = CallIntentEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            intent=result.intent,
            confidence=result.confidence,
            raw_text=event.text,
            classifier_model=result.method,
        )
        await self._producer.produce(
            _TOPIC_INTENT, intent_event, key=event.call_session_id
        )
        log.info(
            "intent_classified",
            session=event.call_session_id,
            intent=result.intent,
            confidence=round(result.confidence, 3),
        )
