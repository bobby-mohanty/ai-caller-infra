"""Admission Controller dependency injection."""

from __future__ import annotations

import os
from functools import lru_cache

from services.admission_controller.token_bucket import AdmissionStore


@lru_cache
def get_admission_store() -> AdmissionStore:
    return AdmissionStore(
        redis_url=os.environ["REDIS_URL"],
        max_concurrent_calls=int(os.getenv("MAX_CONCURRENT_CALLS", "10000")),
        max_concurrent_per_cluster=int(os.getenv("MAX_CALLS_PER_CLUSTER", "2500")),
    )
