"""Sliding-window latency monitor that toggles Redis routing flags."""

from __future__ import annotations

import asyncio
import os
import time
from collections import deque

import redis.asyncio as aioredis

from shared.utils.logging import get_logger

log = get_logger("traffic_controller.monitor")

_STT_LATENCY_KEY = "metrics:stt:latency_ms"
_STT_ERROR_RATE_KEY = "metrics:stt:error_rate"
_STT_FALLBACK_FLAG = "global:stt_fallback_active"
_DEGRADED_FLAG = "global:degraded_mode_active"

# Thresholds
_STT_P95_LATENCY_THRESHOLD_MS = 1200  # Switch to Whisper above this
_STT_ERROR_RATE_THRESHOLD = 0.05      # 5% error rate triggers fallback
_DEGRADED_MODE_LATENCY_MS = 1800      # Enter degraded mode above this
_RECOVERY_CHECKS = 5                  # Consecutive passing checks to restore normal
_CHECK_INTERVAL_S = 5.0


class TrafficMonitorLoop:
    def __init__(self) -> None:
        self._running = False
        self._redis: aioredis.Redis | None = None  # type: ignore[type-arg]
        self._consecutive_ok = 0
        self._latency_window: deque[float] = deque(maxlen=100)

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
        while self._running:
            try:
                await self._check()
            except Exception as exc:
                log.error("traffic_monitor_error", error=str(exc))
            await asyncio.sleep(_CHECK_INTERVAL_S)

    def stop(self) -> None:
        self._running = False

    async def record_stt_latency(self, latency_ms: float) -> None:
        r = await self._get_redis()
        await r.lpush(_STT_LATENCY_KEY, str(latency_ms))
        await r.ltrim(_STT_LATENCY_KEY, 0, 99)

    async def record_stt_error(self) -> None:
        r = await self._get_redis()
        await r.incr("metrics:stt:error_count_1m")
        await r.expire("metrics:stt:error_count_1m", 60)

    async def _check(self) -> None:
        r = await self._get_redis()
        raw_latencies = await r.lrange(_STT_LATENCY_KEY, 0, -1)
        if not raw_latencies:
            return

        latencies = sorted(float(v) for v in raw_latencies)
        p95 = latencies[int(len(latencies) * 0.95)]

        error_count = int(await r.get("metrics:stt:error_count_1m") or 0)
        total_requests = max(len(latencies), 1)
        error_rate = error_count / total_requests

        fallback_active = (await r.get(_STT_FALLBACK_FLAG)) == "1"
        degraded_active = (await r.get(_DEGRADED_FLAG)) == "1"

        log.info(
            "traffic_check",
            p95_ms=p95,
            error_rate=round(error_rate, 4),
            fallback_active=fallback_active,
            degraded_active=degraded_active,
        )

        if p95 > _DEGRADED_MODE_LATENCY_MS or error_rate > _STT_ERROR_RATE_THRESHOLD * 2:
            if not degraded_active:
                await r.set(_DEGRADED_FLAG, "1")
                await r.set(_STT_FALLBACK_FLAG, "1")
                self._consecutive_ok = 0
                log.warn("degraded_mode_activated", p95_ms=p95, error_rate=error_rate)
        elif p95 > _STT_P95_LATENCY_THRESHOLD_MS or error_rate > _STT_ERROR_RATE_THRESHOLD:
            if not fallback_active:
                await r.set(_STT_FALLBACK_FLAG, "1")
                self._consecutive_ok = 0
                log.warn("stt_fallback_activated", p95_ms=p95, error_rate=error_rate)
        else:
            self._consecutive_ok += 1
            if fallback_active and self._consecutive_ok >= _RECOVERY_CHECKS:
                await r.set(_STT_FALLBACK_FLAG, "0")
                await r.set(_DEGRADED_FLAG, "0")
                log.info("normal_mode_restored", consecutive_ok=self._consecutive_ok)
                self._consecutive_ok = 0
