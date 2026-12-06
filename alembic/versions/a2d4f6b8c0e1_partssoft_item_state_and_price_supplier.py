"""Parts-Soft: состояние строк заказа и соответствие прайсов поставщикам

Revision ID: a2d4f6b8c0e1
Revises: f1c3e5a7b9d2
Create Date: 2026-12-06 12:00:00
"""

import sqlalchemy as sa

from alembic import op

revision = "a2d4f6b8c0e1"
down_revision = "f1c3e5a7b9d2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("customerorderitem", sa.Column("external_state", sa.JSON(), nullable=True))
    op.add_column(
        "customerorderitem",
        sa.Column("external_state_synced_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_table(
        "partssoftpricesupplier",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("price_id", sa.Integer(), nullable=False),
        sa.Column("price_name", sa.String(255), nullable=True),
        sa.Column(
            "provider_id",
            sa.Integer(),
            sa.ForeignKey("provider.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_partssoftpricesupplier_price_id", "partssoftpricesupplier", ["price_id"], unique=True
    )
    op.create_index(
        "ix_partssoftpricesupplier_provider_id", "partssoftpricesupplier", ["provider_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_partssoftpricesupplier_provider_id", table_name="partssoftpricesupplier")
    op.drop_index("ix_partssoftpricesupplier_price_id", table_name="partssoftpricesupplier")
    op.drop_table("partssoftpricesupplier")
    op.drop_column("customerorderitem", "external_state_synced_at")
    op.drop_column("customerorderitem", "external_state")
