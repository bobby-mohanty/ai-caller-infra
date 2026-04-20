"""Add partial index on pending calls for fast scheduler polling.

Revision ID: 002
Revises: 001
Create Date: 2026-04-18
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "002"
down_revision: Union[str, None] = "001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Partial index: only index rows that are pending + not exhausted.
    # On a 10M-row table this index covers <5% of rows, keeping it tiny and hot.
    op.execute(
        """
        CREATE INDEX CONCURRENTLY ix_scheduled_calls_pending_due
            ON scheduled_calls (priority DESC, scheduled_at ASC)
            WHERE status = 'pending'
              AND retry_count < max_attempts
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_scheduled_calls_pending_due")
