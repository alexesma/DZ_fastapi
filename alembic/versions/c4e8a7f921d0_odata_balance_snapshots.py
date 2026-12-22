"""Store the effective time of OData inventory snapshots."""

import sqlalchemy as sa

from alembic import op

revision = "c4e8a7f921d0"
down_revision = "b1e7a2c9d640"
branch_labels = None
depends_on = None


def upgrade():
    for name in ("pending_snapshot_at", "snapshot_at"):
        op.add_column("onecodata_catalog_state", sa.Column(name, sa.DateTime(timezone=True)))


def downgrade():
    for name in ("snapshot_at", "pending_snapshot_at"):
        op.drop_column("onecodata_catalog_state", name)
