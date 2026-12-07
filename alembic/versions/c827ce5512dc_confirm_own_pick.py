"""Separate picking confirmation from label printing."""

import sqlalchemy as sa

from alembic import op

revision = "c827ce5512dc"
down_revision = "b374ace920df"
branch_labels = None
depends_on = None
TABLE = "customerorderpicklabel"


def upgrade():
    op.add_column(TABLE, sa.Column("picked_at", sa.DateTime(timezone=True)))
    op.add_column(TABLE, sa.Column("picked_by_user_id", sa.Integer(),
                                   sa.ForeignKey("app_user.id", ondelete="SET NULL")))
    # Previously printing itself constituted picking. No operator attribution.
    op.execute("UPDATE customerorderpicklabel SET picked_at=printed_at WHERE cancelled_at IS NULL")


def downgrade():
    op.drop_column(TABLE, "picked_by_user_id")
    op.drop_column(TABLE, "picked_at")
