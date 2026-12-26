"""one c invoice requests

Revision ID: d52a1b8e0c23
Revises: c41f0a7d9b12
"""

import sqlalchemy as sa

from alembic import op

revision = "d52a1b8e0c23"
down_revision = "c41f0a7d9b12"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "onecinvoice",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "customer_order_id", sa.Integer(),
            sa.ForeignKey("customerorder.id", ondelete="CASCADE"),
            nullable=False, unique=True,
        ),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("ref", sa.String(length=36), nullable=False),
        sa.Column("number", sa.String(length=32), nullable=True),
        sa.Column("date", sa.String(length=32), nullable=True),
        sa.Column("amount", sa.Numeric(14, 2), nullable=True),
        sa.Column("error", sa.String(length=500), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("onecinvoice")
