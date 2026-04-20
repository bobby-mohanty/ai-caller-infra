"""STT service dependency injection."""

from __future__ import annotations

import os
from functools import lru_cache

from shared.utils.kafka import KafkaProducerClient
from shared.vault.client import VaultClient


@lru_cache
def get_vault() -> VaultClient:
    return VaultClient(
        vault_addr=os.environ["VAULT_ADDR"],
        role_id=os.environ["VAULT_ROLE_ID"],
        secret_id=os.environ["VAULT_SECRET_ID"],
    )


@lru_cache
def get_kafka_producer() -> KafkaProducerClient:
    return KafkaProducerClient(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    )
