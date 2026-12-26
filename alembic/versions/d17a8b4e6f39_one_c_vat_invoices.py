"""one c vat invoices

Revision ID: d17a8b4e6f39
Revises: c06f7a3d5e48
Create Date: 2026-12-26

"""

import sqlalchemy as sa

from alembic import op

revision = "d17a8b4e6f39"
down_revision = "c06f7a3d5e48"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "oncenterpriseconfig", sa.Column("vat_invoices_since", sa.Date(), nullable=True)
    )
    op.create_table(
        "onecvatinvoice",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(20), nullable=False),
        sa.Column("source_id", sa.Integer(), nullable=False),
        sa.Column("event_id", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(12), nullable=False),
        sa.Column("number", sa.String(32), nullable=True),
        sa.Column("date", sa.String(32), nullable=True),
        sa.Column("error", sa.String(500), nullable=True),
        sa.Column("checked_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("kind", "source_id", name="uq_onecvatinvoice_source"),
    )


def downgrade() -> None:
    op.drop_table("onecvatinvoice")
    op.drop_column("oncenterpriseconfig", "vat_invoices_since")
