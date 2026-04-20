"""HashiCorp Vault client — async, with in-process TTL-aware secret cache."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import hvac

from shared.utils.logging import get_logger

log = get_logger(__name__)

_CACHE_TTL_S = 300  # Refresh secrets every 5 min


class _CachedSecret:
    __slots__ = ("value", "expires_at")

    def __init__(self, value: Any, ttl: float) -> None:
        self.value = value
        self.expires_at = time.monotonic() + ttl


class VaultClient:
    """Thin async wrapper around hvac with a per-path secret cache."""

    def __init__(
        self,
        vault_addr: str,
        role_id: str,
        secret_id: str,
        mount_point: str = "secret",
    ) -> None:
        self._client = hvac.Client(url=vault_addr)
        self._role_id = role_id
        self._secret_id = secret_id
        self._mount = mount_point
        self._cache: dict[str, _CachedSecret] = {}
        self._lock = asyncio.Lock()

    async def _ensure_authenticated(self) -> None:
        if not self._client.is_authenticated():
            await asyncio.to_thread(
                self._client.auth.approle.login,
                role_id=self._role_id,
                secret_id=self._secret_id,
            )
            log.info("vault_authenticated")

    async def get_secret(self, path: str, key: str) -> str:
        cache_key = f"{path}/{key}"
        async with self._lock:
            cached = self._cache.get(cache_key)
            if cached and time.monotonic() < cached.expires_at:
                return cached.value  # type: ignore[return-value]

            await self._ensure_authenticated()
            response = await asyncio.to_thread(
                self._client.secrets.kv.read_secret_version,
                path=path,
                mount_point=self._mount,
            )
            data: dict[str, str] = response["data"]["data"]
            for k, v in data.items():
                self._cache[f"{path}/{k}"] = _CachedSecret(v, _CACHE_TTL_S)

            return data[key]

    async def get_secret_map(self, path: str) -> dict[str, str]:
        await self._ensure_authenticated()
        response = await asyncio.to_thread(
            self._client.secrets.kv.read_secret_version,
            path=path,
            mount_point=self._mount,
        )
        data: dict[str, str] = response["data"]["data"]
        for k, v in data.items():
            self._cache[f"{path}/{k}"] = _CachedSecret(v, _CACHE_TTL_S)
        return data
