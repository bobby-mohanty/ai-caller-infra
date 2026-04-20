"""Redis-backed token bucket + semaphore for admission control.

Two layers:
 1. Global semaphore: total concurrent calls across all clusters
 2. Per-cluster semaphore: prevents one cluster overwhelming FreeSWITCH
"""

from __future__ import annotations

import redis.asyncio as aioredis
from redis.asyncio import Redis

from shared.utils.logging import get_logger

log = get_logger("admission.token_bucket")

_GLOBAL_SLOT_KEY = "admission:global:active_calls"
_CLUSTER_SLOT_PREFIX = "admission:cluster"

# Lua script — atomic increment + cap check
_ACQUIRE_LUA = """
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

_RELEASE_LUA = """
local key = KEYS[1]
local val = redis.call('GET', key)
if val and tonumber(val) > 0 then
    return redis.call('DECR', key)
end
return 0
"""


class AdmissionStore:
    def __init__(
        self,
        redis_url: str,
        max_concurrent_calls: int,
        max_concurrent_per_cluster: int,
    ) -> None:
        self._url = redis_url
        self._max_global = max_concurrent_calls
        self._max_per_cluster = max_concurrent_per_cluster
        self._redis: Redis | None = None  # type: ignore[type-arg]
        self._acquire_sha: str = ""
        self._release_sha: str = ""

    async def connect(self) -> None:
        self._redis = await aioredis.from_url(
            self._url,
            encoding="utf-8",
            decode_responses=True,
            max_connections=100,
        )
        self._acquire_sha = await self._redis.script_load(_ACQUIRE_LUA)
        self._release_sha = await self._redis.script_load(_RELEASE_LUA)
        log.info("admission_store_connected")

    async def disconnect(self) -> None:
        if self._redis:
            await self._redis.aclose()

    def _r(self) -> Redis:  # type: ignore[type-arg]
        assert self._redis is not None
        return self._redis

    async def try_acquire(self, cluster_name: str) -> bool:
        """Attempt to acquire a call slot. Returns True on success."""
        global_ok: int = await self._r().evalsha(
            self._acquire_sha, 1, _GLOBAL_SLOT_KEY, str(self._max_global)
        )
        if not global_ok:
            log.warn("admission_denied_global", cluster=cluster_name)
            return False

        cluster_key = f"{_CLUSTER_SLOT_PREFIX}:{cluster_name}"
        cluster_ok: int = await self._r().evalsha(
            self._acquire_sha, 1, cluster_key, str(self._max_per_cluster)
        )
        if not cluster_ok:
            # Roll back global increment
            await self._r().evalsha(self._release_sha, 1, _GLOBAL_SLOT_KEY)
            log.warn("admission_denied_cluster", cluster=cluster_name)
            return False

        return True

    async def release(self, cluster_name: str) -> None:
        await self._r().evalsha(self._release_sha, 1, _GLOBAL_SLOT_KEY)
        cluster_key = f"{_CLUSTER_SLOT_PREFIX}:{cluster_name}"
        await self._r().evalsha(self._release_sha, 1, cluster_key)

    async def current_active(self) -> dict[str, int]:
        r = self._r()
        global_count = int(await r.get(_GLOBAL_SLOT_KEY) or 0)
        keys = await r.keys(f"{_CLUSTER_SLOT_PREFIX}:*")
        cluster_counts: dict[str, int] = {}
        for key in keys:
            cluster_name = key.split(":", 2)[-1]
            cluster_counts[cluster_name] = int(await r.get(key) or 0)
        return {"global": global_count, "clusters": cluster_counts}  # type: ignore[return-value]
