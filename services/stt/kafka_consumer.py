"""STT Kafka consumer — audio.stream.in → transcription.partial / transcription.final."""

from __future__ import annotations

import asyncio
import base64
import os
import time
from collections import defaultdict

import redis.asyncio as aioredis

from services.stt.dependencies import get_kafka_producer
from services.stt.google_stt import GoogleSTTClient
from services.stt.whisper_stt import WhisperSTTClient
from shared.schemas.audio_stream import AudioStreamInEvent
from shared.schemas.transcription import TranscriptionFinalEvent, TranscriptionPartialEvent
from shared.utils.kafka import KafkaConsumerClient, KafkaProducerClient
from shared.utils.logging import get_logger
from shared.utils.pii_masker import mask_pii

log = get_logger("stt.consumer")

_TOPIC_AUDIO_IN = "call.audio.stream.in"
_TOPIC_PARTIAL = "call.transcription.partial"
_TOPIC_FINAL = "call.transcription.final"
_STT_FALLBACK_FLAG = "global:stt_fallback_active"
_DEGRADED_FLAG = "global:degraded_mode_active"

# In degraded mode, buffer more audio before sending to STT (higher chunks → lower API cost)
_NORMAL_BUFFER_CHUNKS = 3   # ~300-500ms each → ~1s per call
_DEGRADED_BUFFER_CHUNKS = 6


class STTConsumer:
    def __init__(self, worker_id: int) -> None:
        self._worker_id = worker_id
        self._producer = get_kafka_producer()
        self._dlq_producer = KafkaProducerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        )
        self._consumer = KafkaConsumerClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id=f"stt-group",
            topics=[_TOPIC_AUDIO_IN],
            dlq_producer=self._dlq_producer,
        )
        self._redis: aioredis.Redis | None = None  # type: ignore[type-arg]
        # Per-session audio chunk buffers (for degraded mode batching)
        self._audio_buffers: dict[str, list[AudioStreamInEvent]] = defaultdict(list)
        self._google_clients: dict[str, GoogleSTTClient] = {}
        self._whisper = WhisperSTTClient()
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
            event = AudioStreamInEvent.model_validate(raw_msg)
            asyncio.create_task(self._handle_chunk(event))

    def stop(self) -> None:
        self._running = False
        self._consumer.stop()

    async def _handle_chunk(self, event: AudioStreamInEvent) -> None:
        r = await self._get_redis()
        use_fallback = (await r.get(_STT_FALLBACK_FLAG)) == "1"
        degraded = (await r.get(_DEGRADED_FLAG)) == "1"

        buffer_threshold = _DEGRADED_BUFFER_CHUNKS if degraded else _NORMAL_BUFFER_CHUNKS
        self._audio_buffers[event.call_session_id].append(event)

        flush = (
            event.is_final
            or len(self._audio_buffers[event.call_session_id]) >= buffer_threshold
        )
        if not flush:
            return

        chunks = self._audio_buffers.pop(event.call_session_id, [])
        raw_audio = b"".join(
            base64.b64decode(c.audio_bytes_b64) for c in chunks
        )

        t_start = time.monotonic()
        try:
            if use_fallback:
                await self._transcribe_whisper(event, chunks, raw_audio)
            else:
                await self._transcribe_google(event, chunks, raw_audio)
        except Exception as exc:
            log.error("stt_transcription_failed", session=event.call_session_id, error=str(exc))
            # Record error to traffic controller metrics key
            await r.incr("metrics:stt:error_count_1m")
            await r.expire("metrics:stt:error_count_1m", 60)

        latency_ms = int((time.monotonic() - t_start) * 1000)
        await r.lpush("metrics:stt:latency_ms", str(latency_ms))
        await r.ltrim("metrics:stt:latency_ms", 0, 99)

    async def _transcribe_google(
        self,
        event: AudioStreamInEvent,
        chunks: list[AudioStreamInEvent],
        raw_audio: bytes,
    ) -> None:
        async def _audio_gen():
            yield raw_audio

        client = GoogleSTTClient(sample_rate_hz=event.sample_rate_hz)

        async for result in client.transcribe_stream(_audio_gen()):
            masked_text = mask_pii(result.text)
            if result.is_final:
                final_event = TranscriptionFinalEvent(
                    trace_id=event.trace_id,
                    call_session_id=event.call_session_id,
                    text=masked_text,
                    confidence=result.confidence,
                    chunk_index_start=chunks[0].chunk_index,
                    chunk_index_end=chunks[-1].chunk_index,
                    duration_ms=int(len(raw_audio) / (event.sample_rate_hz * 2) * 1000),
                    stt_engine="google",
                )
                await self._producer.produce(
                    _TOPIC_FINAL, final_event, key=event.call_session_id
                )
            else:
                partial_event = TranscriptionPartialEvent(
                    trace_id=event.trace_id,
                    call_session_id=event.call_session_id,
                    text=masked_text,
                    confidence=result.confidence,
                    chunk_index_start=chunks[0].chunk_index,
                    chunk_index_end=chunks[-1].chunk_index,
                    stt_engine="google",
                )
                await self._producer.produce(
                    _TOPIC_PARTIAL, partial_event, key=event.call_session_id
                )

    async def _transcribe_whisper(
        self,
        event: AudioStreamInEvent,
        chunks: list[AudioStreamInEvent],
        raw_audio: bytes,
    ) -> None:
        result = await self._whisper.transcribe_chunk(raw_audio, event.sample_rate_hz)
        masked_text = mask_pii(result.text)
        final_event = TranscriptionFinalEvent(
            trace_id=event.trace_id,
            call_session_id=event.call_session_id,
            text=masked_text,
            confidence=max(0.0, min(1.0, result.confidence + 1.0)),
            chunk_index_start=chunks[0].chunk_index,
            chunk_index_end=chunks[-1].chunk_index,
            duration_ms=int(len(raw_audio) / (event.sample_rate_hz * 2) * 1000),
            stt_engine="whisper",
        )
        await self._producer.produce(
            _TOPIC_FINAL, final_event, key=event.call_session_id
        )
