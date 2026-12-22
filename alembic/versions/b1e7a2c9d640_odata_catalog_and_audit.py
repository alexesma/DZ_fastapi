"""Cache complete OData catalogues and reconcile exported documents."""

import sqlalchemy as sa

from alembic import op

revision = "b1e7a2c9d640"
down_revision = "a6c9e2f410d3"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("onecexchangeevent", sa.Column("ed_odata_expected", sa.JSON(), nullable=True))
    op.add_column("onecexchangeevent", sa.Column("ed_odata_audit", sa.JSON(), nullable=True))
    op.add_column("onecexchangeevent", sa.Column(
        "ed_odata_checked_at", sa.DateTime(timezone=True), nullable=True))
    op.create_table(
        "onecodata_catalog_state",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(24), nullable=False, unique=True),
        sa.Column("active_scan", sa.String(36)),
        sa.Column("pending_scan", sa.String(36)),
        sa.Column("next_offset", sa.Integer(), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
    )
    op.create_table(
        "onecodata_catalog_entry",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(24), nullable=False),
        sa.Column("scan", sa.String(36), nullable=False),
        sa.Column("ref", sa.String(36), nullable=False),
        sa.Column("match_key", sa.String(512)),
        sa.Column("data", sa.JSON(), nullable=False),
        sa.UniqueConstraint("kind", "scan", "ref", name="uq_onecodata_catalog_ref"),
    )
    op.create_index("ix_onecodata_catalog_match", "onecodata_catalog_entry",
                    ["kind", "scan", "match_key"])


def downgrade():
    op.drop_table("onecodata_catalog_entry")
    op.drop_table("onecodata_catalog_state")
    for name in ("ed_odata_checked_at", "ed_odata_audit", "ed_odata_expected"):
        op.drop_column("onecexchangeevent", name)
