"""diadoc shipment import writes stock off

Revision ID: c9e1a3b5d7f9
Revises: b8d0f2a4c6e8
Create Date: 2026-12-02 10:00:00.000000
"""

import sqlalchemy as sa

from alembic import op

revision = "c9e1a3b5d7f9"
down_revision = "b8d0f2a4c6e8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "shipmentdocument",
        sa.Column("stock_applied_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "shipmentdocumentitem",
        sa.Column("shortage_quantity", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "diadocintegrationsettings",
        sa.Column("shipment_stock_from", sa.Date(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("diadocintegrationsettings", "shipment_stock_from")
    op.drop_column("shipmentdocumentitem", "shortage_quantity")
    op.drop_column("shipmentdocument", "stock_applied_at")
