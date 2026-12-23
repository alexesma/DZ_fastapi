"""Idempotent registration of cash payments in barter accounts."""

import sqlalchemy as sa

from alembic import op

revision = "a23b2bb0f936"
down_revision = "f0c52d1a493b"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "barter_cash_payment",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "account_id",
            sa.Integer(),
            sa.ForeignKey("barter_account.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("request_id", sa.String(36), nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column(
            "customer_payment_id",
            sa.Integer(),
            sa.ForeignKey("customerpayment.id", ondelete="SET NULL"),
        ),
        sa.Column(
            "supplier_payment_id",
            sa.Integer(),
            sa.ForeignKey("supplierpayment.id", ondelete="SET NULL"),
        ),
        sa.Column("created_by", sa.Integer(), sa.ForeignKey("app_user.id", ondelete="SET NULL")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("account_id", "request_id"),
    )


def downgrade():
    op.drop_table("barter_cash_payment")
