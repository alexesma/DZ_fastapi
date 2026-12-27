"""Customer can be served by a second legal entity.

Revision ID: f41a8c2d9b17
Revises: e29b7c1a4f80
"""

import sqlalchemy as sa

from alembic import op

revision = "f41a8c2d9b17"
down_revision = "e29b7c1a4f80"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("customer", sa.Column("company_profile_id", sa.Integer(), nullable=True))
    op.create_foreign_key(
        "fk_customer_company_profile", "customer", "companyprofile",
        ["company_profile_id"], ["id"], ondelete="SET NULL",
    )


def downgrade() -> None:
    op.drop_constraint("fk_customer_company_profile", "customer", type_="foreignkey")
    op.drop_column("customer", "company_profile_id")
