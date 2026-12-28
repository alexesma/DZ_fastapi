"""zzap settings and orders

Revision ID: c7e2a9d4f116
Revises: b4d1f7a92c35
Create Date: 2026-12-28
"""

import sqlalchemy as sa

from alembic import op

revision = "c7e2a9d4f116"
down_revision = "b4d1f7a92c35"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "zzap_settings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("secret", sa.String(2048), nullable=False),
        sa.Column("customer_id", sa.Integer(), sa.ForeignKey("customer.id", ondelete="SET NULL")),
        sa.Column(
            "warehouse_id", sa.Integer(), sa.ForeignKey("warehouse.id", ondelete="SET NULL")
        ),
        sa.Column("synced_at", sa.DateTime(timezone=True)),
        sa.Column("sync_error", sa.String(500)),
    )
    op.create_table(
        "zzap_orders",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("code_order", sa.BigInteger(), nullable=False),
        sa.Column("partnumber", sa.String(255), nullable=False),
        sa.Column("brand", sa.String(255), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("price", sa.Numeric(12, 2), nullable=False),
        sa.Column("code_track", sa.Integer()),
        sa.Column("status_name", sa.String(255)),
        sa.Column("ordered_at", sa.String(32)),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("released", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column(
            "customer_order_id",
            sa.Integer(),
            sa.ForeignKey("customerorder.id", ondelete="SET NULL"),
        ),
        sa.Column("error", sa.String(500)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_zzap_orders_code_order", "zzap_orders", ["code_order"], unique=True)
    op.create_index("ix_zzap_orders_code_track", "zzap_orders", ["code_track"])
    op.create_index(
        "ix_zzap_orders_customer_order_id", "zzap_orders", ["customer_order_id"]
    )


def downgrade() -> None:
    op.drop_table("zzap_orders")
    op.drop_table("zzap_settings")
