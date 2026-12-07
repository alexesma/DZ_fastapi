"""Link Ozon offers, fulfillment, returns and bank transactions."""

import sqlalchemy as sa

from alembic import op

revision = "b42f93e85c10"
down_revision = "a27e9b51c402"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "ozon_offer_links",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.String(64), nullable=False),
        sa.Column("offer_id", sa.String(255), nullable=False),
        sa.Column(
            "autopart_id",
            sa.Integer(),
            sa.ForeignKey("autopart.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("vat_rate", sa.Numeric(5, 2), nullable=False),
        sa.UniqueConstraint("account_id", "offer_id", name="uq_ozon_offer_link"),
    )
    op.create_table(
        "ozon_fulfillments",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "record_id", sa.Integer(), sa.ForeignKey("ozon_records.id"), nullable=False, unique=True
        ),
        sa.Column(
            "order_id", sa.Integer(), sa.ForeignKey("customerorder.id"), nullable=False, unique=True
        ),
        sa.Column("warehouse_id", sa.Integer(), sa.ForeignKey("warehouse.id"), nullable=False),
        sa.Column(
            "shipment_id",
            sa.Integer(),
            sa.ForeignKey("shipmentdocument.id", ondelete="SET NULL"),
            unique=True,
        ),
        sa.Column("assembly_state", sa.String(24), nullable=False),
        sa.Column("package_snapshot", sa.JSON()),
    )
    op.create_table(
        "ozon_return_links",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "record_id", sa.Integer(), sa.ForeignKey("ozon_records.id"), nullable=False, unique=True
        ),
        sa.Column(
            "return_id",
            sa.Integer(),
            sa.ForeignKey("returnfromcustomer.id"),
            nullable=False,
            unique=True,
        ),
    )
    op.create_table(
        "ozon_payout_links",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("record_id", sa.Integer(), sa.ForeignKey("ozon_records.id"), nullable=False),
        sa.Column("payment_index", sa.Integer(), nullable=False),
        sa.Column(
            "transaction_id",
            sa.Integer(),
            sa.ForeignKey("banktransaction.id"),
            nullable=False,
            unique=True,
        ),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("app_user.id", ondelete="SET NULL")),
        sa.Column("payment_snapshot", sa.JSON(), nullable=False),
        sa.UniqueConstraint("record_id", "payment_index", name="uq_ozon_payout_payment"),
    )


def downgrade():
    op.drop_table("ozon_payout_links")
    op.drop_table("ozon_return_links")
    op.drop_table("ozon_fulfillments")
    op.drop_table("ozon_offer_links")
