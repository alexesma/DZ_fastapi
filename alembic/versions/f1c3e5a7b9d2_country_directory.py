"""Editable country directory (OKSM) seeded from the built-in list."""

import sqlalchemy as sa

from alembic import op

revision = "f1c3e5a7b9d2"
down_revision = "e5b7c9d1f3a2"
branch_labels = None
depends_on = None


def upgrade():
    table = op.create_table(
        "country",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("code", sa.String(3), nullable=False),
        sa.Column("alpha2", sa.String(2), nullable=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
    )
    op.create_index("ix_country_code", "country", ["code"], unique=True)

    from dz_fastapi.services.countries import COUNTRIES

    op.bulk_insert(
        table,
        [{"code": c, "alpha2": a, "name": n, "is_active": True} for c, a, n in COUNTRIES],
    )


def downgrade():
    op.drop_index("ix_country_code", table_name="country")
    op.drop_table("country")
