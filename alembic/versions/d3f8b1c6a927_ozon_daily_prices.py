"""ozon daily price publication

Revision ID: d3f8b1c6a927
Revises: c7e2a9d4f116
Create Date: 2026-12-29
"""

import sqlalchemy as sa

from alembic import op

revision = "d3f8b1c6a927"
down_revision = "c7e2a9d4f116"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ozon_price_configs",
        sa.Column("account_id", sa.String(64), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("last_run_at", sa.DateTime(timezone=True)),
        sa.Column("last_result", sa.JSON()),
    )


def downgrade() -> None:
    op.drop_table("ozon_price_configs")
