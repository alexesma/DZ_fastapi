"""ozon stock: update every mapped offer

Revision ID: e5a1c9d7b342
Revises: d3f8b1c6a927
Create Date: 2026-12-29
"""

import sqlalchemy as sa

from alembic import op

revision = "e5a1c9d7b342"
down_revision = "d3f8b1c6a927"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "ozon_stock_configs",
        sa.Column("all_offers", sa.Boolean(), nullable=False, server_default="false"),
    )
    # Владелец магазина включил режим для уже настроенного автообновления
    op.execute("UPDATE ozon_stock_configs SET all_offers = true")


def downgrade() -> None:
    op.drop_column("ozon_stock_configs", "all_offers")
