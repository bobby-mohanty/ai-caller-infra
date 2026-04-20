"""FastAPI dependency injection for the Scheduler service."""

from __future__ import annotations

import os
from functools import lru_cache

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from shared.utils.kafka import KafkaProducerClient
from shared.vault.client import VaultClient


@lru_cache
def get_vault() -> VaultClient:
    return VaultClient(
        vault_addr=os.environ["VAULT_ADDR"],
        role_id=os.environ["VAULT_ROLE_ID"],
        secret_id=os.environ["VAULT_SECRET_ID"],
    )


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


async def get_db_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        vault = get_vault()
        dsn = await vault.get_secret("database/scheduler", "dsn")
        _engine = create_async_engine(
            dsn,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            echo=False,
        )
    return _engine


async def get_session() -> AsyncSession:
    global _session_factory
    if _session_factory is None:
        engine = await get_db_engine()
        _session_factory = async_sessionmaker(engine, expire_on_commit=False)
    return _session_factory()


@lru_cache
def get_kafka_producer() -> KafkaProducerClient:
    return KafkaProducerClient(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    )
