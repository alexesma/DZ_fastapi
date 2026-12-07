"""Second legal entity: link a company profile to the Ozon seller account."""

import sqlalchemy as sa

from alembic import op

revision = "d3a85f0c1e72"
down_revision = "c91d4e7a2b60"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("companyprofile", sa.Column("ozon_account_id", sa.String(64), nullable=True))
    op.create_index(
        "uq_companyprofile_ozon_account",
        "companyprofile",
        ["ozon_account_id"],
        unique=True,
    )


def downgrade():
    op.drop_index("uq_companyprofile_ozon_account", table_name="companyprofile")
    op.drop_column("companyprofile", "ozon_account_id")
