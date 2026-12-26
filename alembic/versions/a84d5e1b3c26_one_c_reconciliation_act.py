"""reconciliation acts from 1C

Revision ID: a84d5e1b3c26
Revises: f74c3d0a2b15
"""

import sqlalchemy as sa

from alembic import op

revision = "a84d5e1b3c26"
down_revision = "f74c3d0a2b15"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "onecreconciliation",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("party_ref", sa.String(length=36), nullable=False),
        sa.Column("party_name", sa.String(length=255), nullable=False),
        sa.Column("date_from", sa.Date(), nullable=False),
        sa.Column("date_to", sa.Date(), nullable=False),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("data", sa.JSON(), nullable=True),
        sa.Column("error", sa.String(length=500), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("onecreconciliation")
