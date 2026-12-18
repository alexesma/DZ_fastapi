"""Cache the exact price history upload timestamp.

Revision ID: a6c9e2f410d3
Revises: f2be03971aa8
"""

import sqlalchemy as sa

from alembic import op

revision = "a6c9e2f410d3"
down_revision = "f2be03971aa8"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "pricelist", sa.Column("history_uploaded_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column(
        "pricelist",
        sa.Column("history_upload_known", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade():
    op.drop_column("pricelist", "history_upload_known")
    op.drop_column("pricelist", "history_uploaded_at")
