"""wildberries offers and stock settings

Revision ID: b4d1f7a92c35
Revises: a7c3e9f15b20
Create Date: 2026-12-28
"""

import sqlalchemy as sa

from alembic import op

revision = "b4d1f7a92c35"
down_revision = "a7c3e9f15b20"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("wb_settings", sa.Column("stock_warehouse_id", sa.BigInteger()))
    op.add_column("wb_settings", sa.Column("stock_mode", sa.String(12)))
    op.add_column("wb_settings", sa.Column("stock_config_id", sa.Integer()))
    op.add_column(
        "wb_settings",
        sa.Column("auto_stock", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_foreign_key(
        "fk_wb_settings_stock_config",
        "wb_settings",
        "providerpricelistconfig",
        ["stock_config_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_table(
        "wb_offers",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("chrt_id", sa.BigInteger(), nullable=False),
        sa.Column("nm_id", sa.BigInteger(), nullable=False),
        sa.Column("article", sa.String(255), nullable=False),
        sa.Column("size", sa.String(64)),
        sa.Column("barcode", sa.String(64)),
        sa.Column("price", sa.Numeric(12, 2)),
        sa.Column("discount", sa.Integer()),
        sa.Column("sent_stock", sa.Integer()),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
        sa.Column("error", sa.String(500)),
    )
    op.create_index("ix_wb_offers_chrt_id", "wb_offers", ["chrt_id"], unique=True)
    op.create_index("ix_wb_offers_nm_id", "wb_offers", ["nm_id"])
    op.create_index("ix_wb_offers_article", "wb_offers", ["article"])


def downgrade() -> None:
    op.drop_table("wb_offers")
    op.drop_constraint("fk_wb_settings_stock_config", "wb_settings", type_="foreignkey")
    for name in ("auto_stock", "stock_config_id", "stock_mode", "stock_warehouse_id"):
        op.drop_column("wb_settings", name)
