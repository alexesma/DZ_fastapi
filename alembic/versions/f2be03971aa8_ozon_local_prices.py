"""Keep a separate local selling price for Ozon offers."""

import sqlalchemy as sa

from alembic import op

revision = "f2be03971aa8"
down_revision = "d65a0e30fb21"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("ozon_records", sa.Column("local_price", sa.Numeric(11, 2), nullable=True))
    op.add_column(
        "ozon_records", sa.Column("local_price_updated_at", sa.DateTime(timezone=True)),
    )


def downgrade():
    op.drop_column("ozon_records", "local_price_updated_at")
    op.drop_column("ozon_records", "local_price")
