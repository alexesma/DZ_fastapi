"""Customer order fulfillment state (shipped / partially shipped / closed)."""

import sqlalchemy as sa

from alembic import op

revision = "a3c91e5d7b20"
down_revision = "d6c1932af8ae"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("customerorder", sa.Column("fulfillment_state", sa.String(16)))
    op.add_column(
        "customerorder",
        sa.Column("fulfillment_closed_at", sa.DateTime(timezone=True)),
    )


def downgrade():
    op.drop_column("customerorder", "fulfillment_closed_at")
    op.drop_column("customerorder", "fulfillment_state")
