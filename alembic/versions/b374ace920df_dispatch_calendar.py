"""Individual dispatch calendars and manual order scheduling."""

import sqlalchemy as sa

from alembic import op

revision = "b374ace920df"
down_revision = "a2d4f6b8c0e1"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("customer", sa.Column("order_reply_mode", sa.String(20), nullable=True))
    op.add_column("customer", sa.Column("dispatch_calendar", sa.JSON(), nullable=True))
    op.add_column("customerorder", sa.Column("dispatch_override", sa.Date(), nullable=True))


def downgrade():
    op.drop_column("customer", "order_reply_mode")
    op.drop_column("customerorder", "dispatch_override")
    op.drop_column("customer", "dispatch_calendar")
