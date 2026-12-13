"""Mark supplier orders that went to the stub address instead of the supplier.

Such an order is "sent" for the scheduler but the supplier never saw it, so
silence must not be read as confirmation.
"""

import sqlalchemy as sa

from alembic import op

revision = "e7b3c9a2d4f6"
down_revision = "c4e8a1d7b9f2"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "supplierorder",
        sa.Column(
            "sent_to_stub", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
    )


def downgrade():
    op.drop_column("supplierorder", "sent_to_stub")
