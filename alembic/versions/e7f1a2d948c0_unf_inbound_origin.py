"""Preserve the origin of documents imported from UNF."""

import sqlalchemy as sa

from alembic import op

revision = "e7f1a2d948c0"
down_revision = "d6e91b4a0f27"
branch_labels = None
depends_on = None


def upgrade():
    for table in ("stockdocument", "shipmentdocument", "supplierorder", "supplierreceipt"):
        op.add_column(table, sa.Column("source_one_c", sa.Boolean(),
                                       nullable=False, server_default=sa.false()))
    for table in ("supplierorder", "supplierreceipt"):
        op.add_column(table, sa.Column("one_c_number", sa.String(50)))


def downgrade():
    for table in ("supplierreceipt", "supplierorder"):
        op.drop_column(table, "one_c_number")
    for table in ("supplierreceipt", "supplierorder", "shipmentdocument", "stockdocument"):
        op.drop_column(table, "source_one_c")
