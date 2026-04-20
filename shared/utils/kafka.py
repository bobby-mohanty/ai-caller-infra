"""Async Kafka producer and consumer base classes using confluent-kafka-python."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any, TypeVar

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import BaseModel

from .logging import get_logger

log = get_logger(__name__)

T = TypeVar("T", bound=BaseModel)

# Topics that always have a corresponding DLQ suffixed with ".dlq"
_DLQ_SUFFIX = ".dlq"


def _build_dlq_name(topic: str) -> str:
    return f"{topic}{_DLQ_SUFFIX}"


class KafkaProducerClient:
    """Thread-safe async wrapper around the confluent-kafka synchronous Producer.

    The underlying librdkafka producer is non-blocking at the network level;
    we offload the poll loop to a background thread via asyncio.to_thread.
    """

    def __init__(self, bootstrap_servers: str, extra_config: dict[str, Any] | None = None) -> None:
        base_config: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 5,
            "retry.backoff.ms": 200,
            "compression.type": "lz4",
            "linger.ms": 5,
            "batch.size": 65536,
        }
        if extra_config:
            base_config.update(extra_config)
        self._producer = Producer(base_config)
        self._loop = asyncio.get_event_loop()

    async def produce(
        self,
        topic: str,
        value: BaseModel,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        payload = value.model_dump_json().encode("utf-8")
        raw_key = key.encode("utf-8") if key else None
        raw_headers = [(k, v.encode()) for k, v in (headers or {}).items()]

        await asyncio.to_thread(
            self._producer.produce,
            topic=topic,
            value=payload,
            key=raw_key,
            headers=raw_headers,
            on_delivery=self._delivery_callback,
        )
        await asyncio.to_thread(self._producer.poll, 0)

    async def flush(self, timeout: float = 10.0) -> None:
        await asyncio.to_thread(self._producer.flush, timeout)

    @staticmethod
    def _delivery_callback(err: KafkaError | None, msg: Any) -> None:
        if err:
            log.error("kafka_delivery_failed", topic=msg.topic(), error=str(err))
        else:
            log.debug("kafka_delivered", topic=msg.topic(), offset=msg.offset())


class KafkaConsumerClient:
    """Async iterator consumer with DLQ routing and at-least-once semantics."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        dlq_producer: KafkaProducerClient,
        extra_config: dict[str, Any] | None = None,
        poll_timeout_s: float = 1.0,
    ) -> None:
        base_config: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300_000,
            "session.timeout.ms": 45_000,
            "isolation.level": "read_committed",
        }
        if extra_config:
            base_config.update(extra_config)
        self._consumer = Consumer(base_config)
        self._consumer.subscribe(topics)
        self._topics = topics
        self._dlq_producer = dlq_producer
        self._poll_timeout = poll_timeout_s
        self._running = False

    async def messages(self) -> AsyncIterator[dict[str, Any]]:
        self._running = True
        try:
            while self._running:
                msg = await asyncio.to_thread(
                    self._consumer.poll, self._poll_timeout
                )
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(msg.error())

                try:
                    body: dict[str, Any] = json.loads(msg.value().decode("utf-8"))
                    yield body
                    await asyncio.to_thread(self._consumer.commit, msg)
                except Exception as exc:
                    log.error(
                        "kafka_consumer_deserialise_error",
                        topic=msg.topic(),
                        error=str(exc),
                    )
                    await self._route_to_dlq(msg)
                    await asyncio.to_thread(self._consumer.commit, msg)
        finally:
            await asyncio.to_thread(self._consumer.close)

    async def _route_to_dlq(self, msg: Any) -> None:
        dlq_topic = _build_dlq_name(msg.topic())
        try:
            await asyncio.to_thread(
                self._dlq_producer._producer.produce,
                topic=dlq_topic,
                value=msg.value(),
                key=msg.key(),
            )
            await asyncio.to_thread(self._dlq_producer._producer.poll, 0)
            log.warn("kafka_dlq_routed", source_topic=msg.topic(), dlq_topic=dlq_topic)
        except Exception as exc:
            log.error("kafka_dlq_route_failed", dlq_topic=dlq_topic, error=str(exc))

    def stop(self) -> None:
        self._running = False


async def ensure_topics(
    bootstrap_servers: str,
    topic_specs: list[dict[str, Any]],
) -> None:
    """Idempotently create Kafka topics (and their DLQ siblings) if missing."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    new_topics: list[NewTopic] = []
    for spec in topic_specs:
        name: str = spec["name"]
        partitions: int = spec.get("partitions", 12)
        replication: int = spec.get("replication_factor", 3)
        config: dict[str, str] = spec.get("config", {})
        new_topics.append(NewTopic(name, partitions, replication, config=config))
        new_topics.append(
            NewTopic(
                _build_dlq_name(name),
                num_partitions=3,
                replication_factor=replication,
                config={"retention.ms": str(7 * 24 * 3600 * 1000)},
            )
        )

    fs = await asyncio.to_thread(admin.create_topics, new_topics)
    for topic, f in fs.items():
        try:
            await asyncio.to_thread(f.result)
            log.info("kafka_topic_created", topic=topic)
        except Exception as exc:
            if "TopicExistsException" in type(exc).__name__:
                log.debug("kafka_topic_exists", topic=topic)
            else:
                log.error("kafka_topic_create_failed", topic=topic, error=str(exc))
