"""Persist manual verification of actual shipped lots for barter reconciliation."""

import sqlalchemy as sa

from alembic import op

revision = "a23b2bb0f937"
down_revision = "a23b2bb0f936"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "barter_item_review",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "account_id",
            sa.Integer(),
            sa.ForeignKey("barter_account.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("month", sa.Date(), nullable=False),
        sa.Column("shipment_item_id", sa.Integer(), nullable=False),
        sa.Column("selections", sa.JSON(), nullable=False),
        sa.Column("review_note", sa.String(2000)),
        sa.Column("reviewed_by", sa.Integer(), sa.ForeignKey("app_user.id", ondelete="SET NULL")),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "month", "shipment_item_id"),
    )
    op.create_index("ix_barter_item_review_account_id", "barter_item_review", ["account_id"])


def downgrade():
    op.drop_table("barter_item_review")
