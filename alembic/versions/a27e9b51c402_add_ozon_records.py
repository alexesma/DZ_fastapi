"""Store Ozon records by seller account and dataset."""

import sqlalchemy as sa

from alembic import op

revision = "a27e9b51c402"
down_revision = "f37a15ef9c40"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "ozon_records",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.String(64), nullable=False),
        sa.Column("dataset", sa.String(20), nullable=False),
        sa.Column("external_id", sa.String(255), nullable=False),
        sa.Column("status", sa.String(128), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("synced_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "dataset", "external_id", name="uq_ozon_record"),
    )


def downgrade():
    op.drop_table("ozon_records")
