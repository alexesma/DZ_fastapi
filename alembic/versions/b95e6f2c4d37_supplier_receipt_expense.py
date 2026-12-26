"""delivery costs of a receipt

Revision ID: b95e6f2c4d37
Revises: a84d5e1b3c26
"""

import sqlalchemy as sa

from alembic import op

revision = "b95e6f2c4d37"
down_revision = "a84d5e1b3c26"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "supplierreceiptexpense",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "receipt_id", sa.Integer(),
            sa.ForeignKey("supplierreceipt.id", ondelete="CASCADE"), nullable=False, index=True,
        ),
        sa.Column("amount", sa.Numeric(14, 2), nullable=False),
        sa.Column("carrier_inn", sa.String(length=12), nullable=False),
        sa.Column("vat_included", sa.Boolean(), nullable=False),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("ref", sa.String(length=36), nullable=False),
        sa.Column("number", sa.String(length=32), nullable=True),
        sa.Column("error", sa.String(length=500), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("supplierreceiptexpense")
