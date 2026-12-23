"""Operational barter accounts and monthly reconciliation."""

import sqlalchemy as sa

from alembic import op

revision = "f0c52d1a493b"
down_revision = "a6c5e1b4d982"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "barter_account",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "provider_id", sa.Integer(), sa.ForeignKey("provider.id"), nullable=False, unique=True
        ),
        sa.Column(
            "customer_id", sa.Integer(), sa.ForeignKey("customer.id"), nullable=False, unique=True
        ),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("start_date", sa.Date(), nullable=False),
        sa.Column("opening_balance", sa.Numeric(14, 2), nullable=True),
        sa.Column("unf_operational", sa.Boolean(), nullable=False),
    )
    op.create_table(
        "barter_month_close",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("barter_account.id"), nullable=False),
        sa.Column("month", sa.Date(), nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("snapshot", sa.JSON(), nullable=False),
        sa.Column("review_note", sa.String(2000), nullable=False),
        sa.Column("reviewed_by", sa.Integer(), sa.ForeignKey("app_user.id", ondelete="SET NULL")),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "month", "fingerprint"),
    )
    op.create_index("ix_barter_month_close_account_id", "barter_month_close", ["account_id"])


def downgrade():
    op.drop_table("barter_month_close")
    op.drop_table("barter_account")
