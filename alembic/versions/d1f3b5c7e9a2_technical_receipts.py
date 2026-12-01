"""technical receipts for imported shipments

Revision ID: d1f3b5c7e9a2
Revises: c9e1a3b5d7f9
Create Date: 2026-12-02 12:00:00.000000
"""

import sqlalchemy as sa

from alembic import op

revision = "d1f3b5c7e9a2"
down_revision = "c9e1a3b5d7f9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "supplierreceipt",
        sa.Column("is_technical", sa.Boolean(), nullable=False, server_default="false"),
    )
    op.add_column(
        "supplierreceipt",
        sa.Column("replaced_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("supplierreceipt", "replaced_at")
    op.drop_column("supplierreceipt", "is_technical")
