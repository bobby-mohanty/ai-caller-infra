"""TTS Kafka consumer — call.tts.output → synthesise → call.audio.stream.out."""

from __future__ import annotations

import asyncio
import base64
import os
import time

import redis.asyncio as aioredis

from services.tts.coqui_tts import CoquiTTSClient
from services.tts.google_tts import GoogleTTSClient
from shared.schemas.audio_stream import AudioEncoding, AudioStreamOutEvent
from shared.schemas.tts import TTSOutputEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger

log = get_logger("tts.consumer")

_TOPIC_TTS_IN = "call.tts.output"
_TOPIC_AUDIO_OUT = "call.audio.stream.out"
_STT_FALLBACK_FLAG = "global:stt_fallback_active"


class TTSConsumer:
    def __init__(self, worker_id: int) -> None:
        self._worker_id = worker_id
        self._producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._dlq_producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="tts-group",
            topics=[_TOPIC_TTS_IN],
            dlq_producer=self._dlq_producer,
        )
        self._google = GoogleTTSClient()
        self._coqui = CoquiTTSClient()
        self._redis: aioredis.Redis | None = None  # type: ignore[type-arg]
        self._running = False

    async def _get_redis(self) -> aioredis.Redis:  # type: ignore[type-arg]
        if self._redis is None:
            self._redis = await aioredis.from_url(
                os.environ["REDIS_URL"],
                encoding="utf-8",
                decode_responses=True,
            )
        return self._redis

    async def run(self) -> None:
        self._running = True
        async for raw_msg in self._consumer.messages():
            if not self._running:
                break
            event = TTSOutputEvent.model_validate(raw_msg)
            asyncio.create_task(self._synthesize(event))

    def stop(self) -> None:
        self._running = False
        self._consumer.stop()

    async def _synthesize(self, event: TTSOutputEvent) -> None:
        r = await self._get_redis()
        use_fallback = (await r.get(_STT_FALLBACK_FLAG)) == "1"

        t_start = time.monotonic()
        is_fallback = False
        engine_used = "google"

        try:
            if use_fallback:
                raise RuntimeError("degraded: using coqui")
            async for chunk_bytes, chunk_idx in self._google.synthesize_chunked(event.text_input):
                await self._emit_chunk(event, chunk_bytes, chunk_idx, "google")
        except Exception as exc:
            log.warn("google_tts_fallback", error=str(exc))
            is_fallback = True
            engine_used = "coqui"
            try:
                async for chunk_bytes, chunk_idx in self._coqui.synthesize_chunked(
                    event.text_input
                ):
                    await self._emit_chunk(event, chunk_bytes, chunk_idx, "coqui")
            except Exception as exc2:
                log.error("coqui_tts_also_failed", error=str(exc2))
                return

        latency_ms = int((time.monotonic() - t_start) * 1000)
        log.info(
            "tts_complete",
            session=event.call_session_id,
            engine=engine_used,
            latency_ms=latency_ms,
            is_fallback=is_fallback,
        )

    async def _emit_chunk(
        self,
        event: TTSOutputEvent,
        chunk_bytes: bytes,
        chunk_idx: int,
        engine: str,
    ) -> None:
        out_event = AudioStreamOutEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            chunk_index=chunk_idx,
            audio_bytes_b64=base64.b64encode(chunk_bytes).decode(),
            encoding=AudioEncoding.LINEAR16,
            sample_rate_hz=8_000,
            source_tts_engine=engine,
        )
        await self._producer.produce(
            _TOPIC_AUDIO_OUT, out_event, key=event.call_session_id
        )
