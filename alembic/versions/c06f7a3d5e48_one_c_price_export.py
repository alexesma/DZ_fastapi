"""price export to 1C

Revision ID: c06f7a3d5e48
Revises: b95e6f2c4d37
"""

import sqlalchemy as sa

from alembic import op

revision = "c06f7a3d5e48"
down_revision = "b95e6f2c4d37"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "onecpriceexport",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("lines", sa.JSON(), nullable=False),
        sa.Column("total", sa.Integer(), nullable=False),
        sa.Column("processed", sa.Integer(), nullable=False),
        sa.Column("written", sa.Integer(), nullable=False),
        sa.Column("error", sa.String(length=500), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("onecpriceexport")
