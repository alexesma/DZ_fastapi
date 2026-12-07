"""Persist the automatic reply claim independently of processing status."""

import sqlalchemy as sa

from alembic import op

revision = "d6c1932af8ae"
down_revision = "c827ce5512dc"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("customerorder", sa.Column("reply_state", sa.String(16)))
    op.execute("UPDATE customerorder SET reply_state='sent' WHERE status='SENT'")


def downgrade():
    op.drop_column("customerorder", "reply_state")
