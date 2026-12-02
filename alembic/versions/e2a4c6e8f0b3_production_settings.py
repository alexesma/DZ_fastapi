"""production consumables settings

Revision ID: e2a4c6e8f0b3
Revises: d1f3b5c7e9a2
Create Date: 2026-12-02 15:00:00.000000
"""

import sqlalchemy as sa

from alembic import op

revision = "e2a4c6e8f0b3"
down_revision = "d1f3b5c7e9a2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "productionsettings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("package_autopart_id", sa.Integer(), sa.ForeignKey("autopart.id"), nullable=True),
        sa.Column("label_autopart_id", sa.Integer(), sa.ForeignKey("autopart.id"), nullable=True),
        sa.Column("auto_backflush", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("package_length_cm", sa.Integer(), nullable=False, server_default="30"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_table("productionsettings")
