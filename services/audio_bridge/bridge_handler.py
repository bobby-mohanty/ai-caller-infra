"""Per-call WebSocket handler — bridges FreeSWITCH audio to/from Kafka."""

from __future__ import annotations

import asyncio
import base64
import json
import os
from typing import Any

from fastapi import WebSocket

from shared.schemas.audio_stream import AudioStreamInEvent, AudioStreamOutEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger

log = get_logger("audio_bridge.handler")

_TOPIC_AUDIO_IN = "call.audio.stream.in"
_TOPIC_AUDIO_OUT = "call.audio.stream.out"

_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


class AudioBridgeHandler:
    """Manages one call's audio I/O over a single WebSocket connection."""

    def __init__(self, session_id: str, websocket: WebSocket) -> None:
        self._session_id = session_id
        self._ws = websocket
        self._chunk_index = 0
        self._producer = KafkaProducerClient(bootstrap_servers=_BOOTSTRAP)
        self._dlq = KafkaProducerClient(bootstrap_servers=_BOOTSTRAP)
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=_BOOTSTRAP,
            group_id=f"audio-bridge-{session_id}",
            topics=[_TOPIC_AUDIO_OUT],
            dlq_producer=self._dlq,
        )
        self._closed = False

    async def run(self) -> None:
        """Run inbound and outbound tasks concurrently."""
        inbound_task = asyncio.create_task(self._receive_from_freeswitch())
        outbound_task = asyncio.create_task(self._send_to_freeswitch())
        done, pending = await asyncio.wait(
            [inbound_task, outbound_task],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        for task in done:
            if exc := task.exception():
                log.error("bridge_task_error", session=self._session_id, error=str(exc))

    async def _receive_from_freeswitch(self) -> None:
        """Receive raw audio from FreeSWITCH, publish to Kafka."""
        while not self._closed:
            try:
                data = await self._ws.receive_bytes()
            except Exception:
                break

            event = AudioStreamInEvent(
                call_session_id=self._session_id,
                chunk_index=self._chunk_index,
                audio_bytes_b64=base64.b64encode(data).decode(),
                encoding="LINEAR16",
                sample_rate_hz=8_000,
            )
            self._chunk_index += 1
            await self._producer.produce(
                _TOPIC_AUDIO_IN, event, key=self._session_id
            )

    async def _send_to_freeswitch(self) -> None:
        """Consume synthesised audio from Kafka, forward to FreeSWITCH."""
        async for raw_msg in self._consumer.messages():
            if self._closed:
                break
            try:
                event = AudioStreamOutEvent.model_validate(raw_msg)
                if event.call_session_id != self._session_id:
                    continue
                audio_bytes = base64.b64decode(event.audio_bytes_b64)
                await self._ws.send_bytes(audio_bytes)
            except Exception as exc:
                log.error(
                    "bridge_outbound_error",
                    session=self._session_id,
                    error=str(exc),
                )

    async def close(self) -> None:
        self._closed = True
        self._consumer.stop()
        await self._producer.flush()
        try:
            await self._ws.close()
        except Exception:
            pass
