"""one c finance snapshot

Revision ID: c41f0a7d9b12
Revises: a23b2bb0f937
"""

import sqlalchemy as sa

from alembic import op

revision = "c41f0a7d9b12"
down_revision = "a23b2bb0f937"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "onecfinancesnapshot",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(length=32), nullable=False, unique=True),
        sa.Column("data", sa.JSON(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("onecfinancesnapshot")
