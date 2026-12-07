"""Track the Ozon posting attached to each box of a split shipment."""

import sqlalchemy as sa

from alembic import op

revision = "f419ba10ec37"
down_revision = "f289ba84c2a1"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("ozon_fulfillments", sa.Column("split_numbers", sa.JSON()))
    op.create_table(
        "ozon_package_postings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.String(64), nullable=False),
        sa.Column(
            "fulfillment_id", sa.Integer(), sa.ForeignKey("ozon_fulfillments.id"), nullable=False
        ),
        sa.Column(
            "package_id",
            sa.Integer(),
            sa.ForeignKey("shipmentpackage.id"),
            nullable=False,
            unique=True,
        ),
        sa.Column("posting_number", sa.String(255), nullable=False),
        sa.UniqueConstraint("account_id", "posting_number", name="uq_ozon_package_posting"),
    )
    op.create_index(
        "ix_ozon_package_postings_fulfillment_id", "ozon_package_postings", ["fulfillment_id"]
    )
    op.add_column(
        "ozon_return_links",
        sa.Column(
            "package_posting_id",
            sa.Integer(),
            sa.ForeignKey("ozon_package_postings.id"),
        ),
    )
    op.create_index(
        "ix_ozon_return_links_package_posting_id", "ozon_return_links", ["package_posting_id"]
    )


def downgrade():
    op.drop_column("ozon_return_links", "package_posting_id")
    op.drop_table("ozon_package_postings")
    op.drop_column("ozon_fulfillments", "split_numbers")
