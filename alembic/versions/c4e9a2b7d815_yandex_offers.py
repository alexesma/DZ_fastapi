"""Яндекс Маркет: товары и источник остатков

Revision ID: c4e9a2b7d815
Revises: b7d4f1a9c602
"""

import sqlalchemy as sa

from alembic import op

revision = "c4e9a2b7d815"
down_revision = "b7d4f1a9c602"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("yandex_settings", sa.Column("stock_mode", sa.String(12)))
    op.add_column(
        "yandex_settings",
        sa.Column(
            "stock_config_id", sa.Integer(),
            sa.ForeignKey("providerpricelistconfig.id", ondelete="SET NULL"),
        ),
    )
    op.add_column(
        "yandex_settings",
        sa.Column("auto_stock", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_table(
        "yandex_offers",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("offer_id", sa.String(255), nullable=False),
        sa.Column("name", sa.String(500)),
        sa.Column("archived", sa.Boolean(), nullable=False),
        sa.Column("market_price", sa.Numeric(12, 2)),
        sa.Column("sent_stock", sa.Integer()),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
        sa.Column("error", sa.String(500)),
    )
    op.create_index("ix_yandex_offers_offer_id", "yandex_offers", ["offer_id"], unique=True)


def downgrade():
    op.drop_table("yandex_offers")
    op.drop_column("yandex_settings", "auto_stock")
    op.drop_column("yandex_settings", "stock_config_id")
    op.drop_column("yandex_settings", "stock_mode")
