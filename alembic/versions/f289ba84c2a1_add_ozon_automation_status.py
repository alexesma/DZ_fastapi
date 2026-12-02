"""Store the last automatic processing result for Ozon records."""

import sqlalchemy as sa

from alembic import op

revision = "f289ba84c2a1"
down_revision = "b42f93e85c10"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("ozon_records", sa.Column("workflow_checked_at", sa.DateTime(timezone=True)))
    op.add_column("ozon_records", sa.Column("workflow_error", sa.String(500)))
    op.add_column("ozon_offer_links", sa.Column("published_stock", sa.Integer()))
    op.add_column("ozon_offer_links", sa.Column("published_warehouse_id", sa.BigInteger()))
    op.add_column("ozon_offer_links", sa.Column("stock_checked_at", sa.DateTime(timezone=True)))
    op.add_column("ozon_offer_links", sa.Column("stock_error", sa.String(500)))


def downgrade():
    op.drop_column("ozon_offer_links", "stock_error")
    op.drop_column("ozon_offer_links", "stock_checked_at")
    op.drop_column("ozon_offer_links", "published_warehouse_id")
    op.drop_column("ozon_offer_links", "published_stock")
    op.drop_column("ozon_records", "workflow_error")
    op.drop_column("ozon_records", "workflow_checked_at")
