"""corrections go to 1C

Revision ID: e63b2c9f1a04
Revises: d52a1b8e0c23
"""

import sqlalchemy as sa

from alembic import op

revision = "e63b2c9f1a04"
down_revision = "d52a1b8e0c23"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "onecorrectiondocument",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(length=10), nullable=False),
        sa.Column("correction_id", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("ref", sa.String(length=36), nullable=False),
        sa.Column("number", sa.String(length=32), nullable=True),
        sa.Column("date", sa.String(length=32), nullable=True),
        sa.Column("error", sa.String(length=500), nullable=True),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("kind", "correction_id", name="uq_onecorrectiondocument_source"),
    )
    op.add_column(
        "supplierreceiptcorrectionitem",
        sa.Column("price_before", sa.DECIMAL(10, 2), nullable=True),
    )
    op.add_column(
        "supplierreceiptcorrectionitem",
        sa.Column("price_after", sa.DECIMAL(10, 2), nullable=True),
    )
    op.drop_constraint("uq_shipmentcorrection_number", "shipmentcorrection", type_="unique")
    op.create_index(
        "uq_shipmentcorrection_number", "shipmentcorrection", ["doc_number"],
        unique=True, postgresql_where=sa.text("doc_number <> 'б/н'"),
    )


def downgrade() -> None:
    op.drop_index("uq_shipmentcorrection_number", table_name="shipmentcorrection")
    op.create_unique_constraint(
        "uq_shipmentcorrection_number", "shipmentcorrection", ["doc_number"]
    )
    op.drop_column("supplierreceiptcorrectionitem", "price_after")
    op.drop_column("supplierreceiptcorrectionitem", "price_before")
    op.drop_table("onecorrectiondocument")
