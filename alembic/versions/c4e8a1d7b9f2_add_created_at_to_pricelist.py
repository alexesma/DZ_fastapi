"""Remember when a supplier price list was loaded.

The price date has no time, so stock already ordered from the supplier the
same day could not be told apart from orders the list already reflects.
"""

import sqlalchemy as sa

from alembic import op

revision = "c4e8a1d7b9f2"
down_revision = "d3a7f928b405"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "pricelist",
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade():
    op.drop_column("pricelist", "created_at")
