"""Route Emex sticker jobs to a dedicated Windows printer."""

import sqlalchemy as sa

from alembic import op

revision = "d3a7f928b405"
down_revision = "a6e4b7f9c102"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "customerpricelistconfig",
        sa.Column("emex_sticker_printer_id", sa.Integer(), nullable=True),
    )
    op.create_foreign_key(
        "fk_emex_sticker_printer", "customerpricelistconfig", "printdevice",
        ["emex_sticker_printer_id"], ["id"], ondelete="SET NULL",
    )
    op.add_column("printjob", sa.Column("pdf_base64", sa.Text(), nullable=True))
    op.add_column("printjob", sa.Column("emex_context", sa.JSON(), nullable=True))


def downgrade():
    op.drop_column("printjob", "emex_context")
    op.drop_column("printjob", "pdf_base64")
    op.drop_constraint("fk_emex_sticker_printer", "customerpricelistconfig", type_="foreignkey")
    op.drop_column("customerpricelistconfig", "emex_sticker_printer_id")
