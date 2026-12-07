"""Link shipment backflush and its UNF documents.

Revision ID: f37a15ef9c40
Revises: e2a4c6e8f0b3
"""

import sqlalchemy as sa

from alembic import op

revision = "f37a15ef9c40"
down_revision = "e2a4c6e8f0b3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "productionwave",
        sa.Column(
            "source_shipment_item_id",
            sa.Integer(),
            sa.ForeignKey("shipmentdocumentitem.id", ondelete="RESTRICT"),
        ),
    )
    op.create_index(
        "ix_productionwave_source_shipment_item_id", "productionwave", ["source_shipment_item_id"]
    )
    op.add_column(
        "stockdocument",
        sa.Column(
            "source_production_wave_id",
            sa.Integer(),
            sa.ForeignKey("productionwave.id", ondelete="RESTRICT"),
        ),
    )
    op.create_index(
        "ix_stockdocument_source_production_wave_id", "stockdocument", ["source_production_wave_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_stockdocument_source_production_wave_id", table_name="stockdocument")
    op.drop_column("stockdocument", "source_production_wave_id")
    op.drop_index("ix_productionwave_source_shipment_item_id", table_name="productionwave")
    op.drop_column("productionwave", "source_shipment_item_id")
