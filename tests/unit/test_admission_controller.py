"""Unit tests for the Redis token bucket admission controller."""

from __future__ import annotations

import pytest
import pytest_asyncio
import fakeredis.aioredis as fake_aioredis

from services.admission_controller.token_bucket import AdmissionStore


@pytest_asyncio.fixture
async def store(fake_redis):
    s = AdmissionStore(
        redis_url="redis://localhost",
        max_concurrent_calls=5,
        max_concurrent_per_cluster=3,
    )
    # Inject the fake redis directly
    s._redis = fake_redis
    # Load Lua scripts into fake redis
    s._acquire_sha = await fake_redis.script_load(
        """
        local key = KEYS[1]
        local max = tonumber(ARGV[1])
        local current = redis.call('INCR', key)
        redis.call('EXPIRE', key, 3600)
        if current > max then
            redis.call('DECR', key)
            return 0
        end
        return 1
        """
    )
    s._release_sha = await fake_redis.script_load(
        """
        local key = KEYS[1]
        local val = redis.call('GET', key)
        if val and tonumber(val) > 0 then
            return redis.call('DECR', key)
        end
        return 0
        """
    )
    return s


@pytest.mark.asyncio
async def test_acquire_within_limit(store):
    for _ in range(3):
        result = await store.try_acquire("cluster-1")
        assert result is True


@pytest.mark.asyncio
async def test_acquire_exceeds_cluster_limit(store):
    for _ in range(3):
        await store.try_acquire("cluster-1")
    result = await store.try_acquire("cluster-1")
    assert result is False


@pytest.mark.asyncio
async def test_acquire_exceeds_global_limit(store):
    for _ in range(5):
        await store.try_acquire("cluster-1")
    result = await store.try_acquire("cluster-1")
    assert result is False


@pytest.mark.asyncio
async def test_release_restores_slot(store):
    await store.try_acquire("cluster-1")
    await store.try_acquire("cluster-1")
    await store.try_acquire("cluster-1")
    # cluster-1 now at max
    assert await store.try_acquire("cluster-1") is False
    # Release one
    await store.release("cluster-1")
    assert await store.try_acquire("cluster-1") is True


@pytest.mark.asyncio
async def test_multiple_clusters_independent(store):
    # Fill cluster-1 to its cluster limit
    for _ in range(3):
        await store.try_acquire("cluster-1")
    # cluster-2 should still work (global limit is 5)
    result = await store.try_acquire("cluster-2")
    assert result is True
