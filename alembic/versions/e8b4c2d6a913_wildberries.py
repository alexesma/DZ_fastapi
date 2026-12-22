"""Wildberries: настройки, карточки и сборочные задания

Revision ID: e8b4c2d6a913
Revises: d7a3c1f9e246
"""

import sqlalchemy as sa

from alembic import op

revision = "e8b4c2d6a913"
down_revision = "d7a3c1f9e246"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "wb_settings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("secret", sa.String(2048), nullable=False),
        sa.Column("seller_id", sa.String(64)),
        sa.Column("seller_name", sa.String(255)),
        sa.Column("customer_id", sa.Integer(), sa.ForeignKey("customer.id", ondelete="SET NULL")),
        sa.Column(
            "warehouse_id", sa.Integer(), sa.ForeignKey("warehouse.id", ondelete="SET NULL")
        ),
        sa.Column("synced_at", sa.DateTime(timezone=True)),
        sa.Column("sync_error", sa.String(500)),
    )
    op.create_table(
        "wb_cards",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("nm_id", sa.BigInteger(), nullable=False),
        sa.Column("vendor_code", sa.String(255), nullable=False),
        sa.Column("name", sa.String(500)),
        sa.Column("image", sa.String(1000)),
        sa.Column("need_kiz", sa.Boolean(), nullable=False),
    )
    op.create_index("ix_wb_cards_nm_id", "wb_cards", ["nm_id"], unique=True)
    op.create_index("ix_wb_cards_vendor_code", "wb_cards", ["vendor_code"])
    op.create_table(
        "wb_orders",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("order_id", sa.BigInteger(), nullable=False),
        sa.Column("article", sa.String(255), nullable=False),
        sa.Column("supplier_status", sa.String(32), nullable=False),
        sa.Column("wb_status", sa.String(32)),
        sa.Column("supply_id", sa.String(64)),
        sa.Column("assembled", sa.Boolean(), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("sticker", sa.String(32)),
        sa.Column(
            "customer_order_id", sa.Integer(),
            sa.ForeignKey("customerorder.id", ondelete="SET NULL"),
        ),
        sa.Column("error", sa.String(500)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_wb_orders_order_id", "wb_orders", ["order_id"], unique=True)
    for column in ("supplier_status", "supply_id", "customer_order_id"):
        op.create_index(f"ix_wb_orders_{column}", "wb_orders", [column])


def downgrade():
    op.drop_table("wb_orders")
    op.drop_table("wb_cards")
    op.drop_table("wb_settings")
