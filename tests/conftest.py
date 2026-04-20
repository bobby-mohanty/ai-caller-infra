"""Shared pytest fixtures for the AI Caller test suite."""

from __future__ import annotations

import asyncio
import uuid
from typing import AsyncIterator

import fakeredis.aioredis as fake_aioredis
import pytest
import pytest_asyncio


@pytest.fixture(scope="session")
def event_loop_policy():
    return asyncio.DefaultEventLoopPolicy()


@pytest.fixture
def session_id() -> str:
    return str(uuid.uuid4())


@pytest.fixture
def trace_id() -> str:
    return str(uuid.uuid4())


@pytest_asyncio.fixture
async def fake_redis():
    """In-process fake Redis — no external dependency required."""
    r = await fake_aioredis.FakeRedis(decode_responses=True)
    yield r
    await r.aclose()
