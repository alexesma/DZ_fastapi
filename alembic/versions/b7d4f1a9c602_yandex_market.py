"""Яндекс Маркет: настройки и заказы

Revision ID: b7d4f1a9c602
Revises: a8c3e5f1b274
"""

import sqlalchemy as sa

from alembic import op

revision = "b7d4f1a9c602"
down_revision = "a8c3e5f1b274"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "yandex_settings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("secret", sa.String(1024), nullable=False),
        sa.Column("business_id", sa.BigInteger()),
        sa.Column("campaigns", sa.JSON(), nullable=False),
        sa.Column("customer_id", sa.Integer(), sa.ForeignKey("customer.id", ondelete="SET NULL")),
        sa.Column(
            "warehouse_id", sa.Integer(), sa.ForeignKey("warehouse.id", ondelete="SET NULL")
        ),
        sa.Column("synced_at", sa.DateTime(timezone=True)),
        sa.Column("sync_error", sa.String(500)),
    )
    op.create_table(
        "yandex_orders",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("order_id", sa.BigInteger(), nullable=False),
        sa.Column("campaign_id", sa.BigInteger(), nullable=False),
        sa.Column("program_type", sa.String(12), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("substatus", sa.String(64)),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column(
            "customer_order_id", sa.Integer(),
            sa.ForeignKey("customerorder.id", ondelete="SET NULL"),
        ),
        sa.Column("error", sa.String(500)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_yandex_orders_order_id", "yandex_orders", ["order_id"], unique=True)
    op.create_index("ix_yandex_orders_status", "yandex_orders", ["status"])
    op.create_index(
        "ix_yandex_orders_customer_order_id", "yandex_orders", ["customer_order_id"]
    )


def downgrade():
    op.drop_table("yandex_orders")
    op.drop_table("yandex_settings")
