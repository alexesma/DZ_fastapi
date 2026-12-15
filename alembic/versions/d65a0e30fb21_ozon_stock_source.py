"""Store the source and selected offers for automatic Ozon stock publication."""

import sqlalchemy as sa

from alembic import op

revision = "d65a0e30fb21"
down_revision = "b1f4d8c2a6e9"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "ozon_stock_configs",
        sa.Column("account_id", sa.String(64), primary_key=True),
        sa.Column("mode", sa.String(12), nullable=False),
        sa.Column("provider_config_id", sa.Integer(), sa.ForeignKey(
            "providerpricelistconfig.id", ondelete="SET NULL",
        )),
        sa.Column("offer_ids", sa.JSON(), nullable=False),
    )


def downgrade():
    op.drop_table("ozon_stock_configs")
