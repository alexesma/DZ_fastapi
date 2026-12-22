"""Общая реализация Ozon: несколько отправлений в одном документе

Revision ID: d5a1f7c3b942
Revises: e7f1a2d948c0
"""

from alembic import op

revision = "d5a1f7c3b942"
down_revision = "e7f1a2d948c0"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE ozon_fulfillments "
        "DROP CONSTRAINT IF EXISTS ozon_fulfillments_shipment_id_key"
    )
    op.create_index(
        "ix_ozon_fulfillments_shipment_id", "ozon_fulfillments", ["shipment_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_ozon_fulfillments_shipment_id", "ozon_fulfillments")
    op.create_unique_constraint(
        "ozon_fulfillments_shipment_id_key", "ozon_fulfillments", ["shipment_id"]
    )
