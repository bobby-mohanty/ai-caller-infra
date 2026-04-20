"""Create scheduled_calls table.

Revision ID: 001
Revises: -
Create Date: 2026-04-18
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "scheduled_calls",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("call_session_id", sa.String(length=36), nullable=False),
        sa.Column("batch_id", sa.String(length=64), nullable=False),
        sa.Column("campaign_id", sa.String(length=64), nullable=False),
        sa.Column(
            "customer_id",
            sa.String(length=64),
            nullable=False,
            comment="Tokenised customer reference — no raw PII",
        ),
        sa.Column("phone_number_token", sa.String(length=256), nullable=False),
        sa.Column("cluster_mapping", sa.String(length=64), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="2"),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="pending"),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="3"),
        sa.Column(
            "scheduled_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.Column(
            "last_attempt_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("call_session_id", name="uq_scheduled_calls_session_id"),
    )

    op.create_index(
        "ix_scheduled_calls_status_scheduled_at",
        "scheduled_calls",
        ["status", "scheduled_at"],
    )
    op.create_index(
        "ix_scheduled_calls_batch_id",
        "scheduled_calls",
        ["batch_id"],
    )
    op.create_index(
        "ix_scheduled_calls_campaign_id",
        "scheduled_calls",
        ["campaign_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_scheduled_calls_campaign_id", table_name="scheduled_calls")
    op.drop_index("ix_scheduled_calls_batch_id", table_name="scheduled_calls")
    op.drop_index("ix_scheduled_calls_status_scheduled_at", table_name="scheduled_calls")
    op.drop_table("scheduled_calls")
