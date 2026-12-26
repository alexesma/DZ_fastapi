"""invoice payment from 1C

Revision ID: f74c3d0a2b15
Revises: e63b2c9f1a04
"""

import sqlalchemy as sa

from alembic import op

revision = "f74c3d0a2b15"
down_revision = "e63b2c9f1a04"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("onecinvoice", sa.Column("paid", sa.Numeric(14, 2), nullable=True))
    op.add_column(
        "onecinvoice", sa.Column("paid_checked_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("onecinvoice", "paid_checked_at")
    op.drop_column("onecinvoice", "paid")
