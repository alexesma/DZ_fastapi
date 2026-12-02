"""Add kit composition for nomenclature items (KIT sets)."""

import sqlalchemy as sa

from alembic import op

revision = "c91d4e7a2b60"
down_revision = "f419ba10ec37"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "autopart_kit_components",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "kit_autopart_id",
            sa.Integer(),
            sa.ForeignKey("autopart.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "component_autopart_id",
            sa.Integer(),
            sa.ForeignKey("autopart.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.UniqueConstraint("kit_autopart_id", "component_autopart_id", name="uq_kit_component"),
        sa.CheckConstraint("quantity > 0", name="ck_kit_component_quantity"),
        sa.CheckConstraint("kit_autopart_id <> component_autopart_id", name="ck_kit_not_itself"),
    )
    op.create_index(
        "ix_autopart_kit_components_kit_autopart_id", "autopart_kit_components", ["kit_autopart_id"]
    )
    op.create_index(
        "ix_autopart_kit_components_component_autopart_id",
        "autopart_kit_components",
        ["component_autopart_id"],
    )


def downgrade():
    op.drop_table("autopart_kit_components")
