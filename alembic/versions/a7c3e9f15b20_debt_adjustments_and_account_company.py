"""Debt adjustments and the company of a bank account.

Revision ID: a7c3e9f15b20
Revises: f41a8c2d9b17
"""

import sqlalchemy as sa

from alembic import op

revision = "a7c3e9f15b20"
down_revision = "f41a8c2d9b17"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("bankaccount", sa.Column("company_profile_id", sa.Integer(), nullable=True))
    op.create_foreign_key(
        "fk_bankaccount_company_profile", "bankaccount", "companyprofile",
        ["company_profile_id"], ["id"], ondelete="SET NULL",
    )
    op.create_table(
        "debtadjustment",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("customer_id", sa.Integer(),
                  sa.ForeignKey("customer.id", ondelete="CASCADE"), nullable=True),
        sa.Column("provider_id", sa.Integer(),
                  sa.ForeignKey("provider.id", ondelete="CASCADE"), nullable=True),
        sa.Column("company_profile_id", sa.Integer(),
                  sa.ForeignKey("companyprofile.id", ondelete="SET NULL"), nullable=True),
        sa.Column("adjustment_date", sa.Date(), nullable=False),
        sa.Column("amount", sa.DECIMAL(15, 2), nullable=False),
        sa.Column("comment", sa.String(500), nullable=True),
        sa.Column("created_by_user_id", sa.Integer(),
                  sa.ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_debtadjustment_customer_id", "debtadjustment", ["customer_id"])
    op.create_index("ix_debtadjustment_provider_id", "debtadjustment", ["provider_id"])


def downgrade() -> None:
    op.drop_table("debtadjustment")
    op.drop_constraint("fk_bankaccount_company_profile", "bankaccount", type_="foreignkey")
    op.drop_column("bankaccount", "company_profile_id")
