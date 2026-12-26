"""stock order cancelled status

Revision ID: e29b7c1a4f80
Revises: d17a8b4e6f39
Create Date: 2026-12-26

"""

from alembic import op

revision = "e29b7c1a4f80"
down_revision = "d17a8b4e6f39"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("ALTER TYPE stockorderstatus ADD VALUE IF NOT EXISTS 'CANCELLED'")


def downgrade():
    pass
