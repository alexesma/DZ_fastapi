"""Preserve complete incoming EnterpriseData document XML."""

import sqlalchemy as sa

from alembic import op

revision = "d6e91b4a0f27"
down_revision = "c4e8a7f921d0"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("onecforeigndocument", sa.Column("source_xml", sa.Text()))
    op.create_index("ix_onecexchangeevent_ed_unf_ref", "onecexchangeevent", ["ed_unf_ref"])
    op.add_column("shipmentdocument", sa.Column(
        "unf_numbering_requested", sa.Boolean(), nullable=False, server_default=sa.false()
    ))
    for table in ("returnfromcustomer", "returntosupplier"):
        op.add_column(table, sa.Column("source_one_c", sa.Boolean(),
                                       nullable=False, server_default=sa.false()))


def downgrade():
    for table in ("returnfromcustomer", "returntosupplier"):
        op.drop_column(table, "source_one_c")
    op.drop_column("shipmentdocument", "unf_numbering_requested")
    op.drop_index("ix_onecexchangeevent_ed_unf_ref", table_name="onecexchangeevent")
    op.drop_column("onecforeigndocument", "source_xml")
