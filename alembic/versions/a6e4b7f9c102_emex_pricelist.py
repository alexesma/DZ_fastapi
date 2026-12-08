"""Configure Emex API delivery and order import per customer price list."""

import sqlalchemy as sa

from alembic import op

revision = "a6e4b7f9c102"
down_revision = "f49b1c2a6e53"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("customerpricelistconfig", sa.Column("emex_price_list_code", sa.String(4)))
    op.add_column("customerpricelistconfig", sa.Column(
        "emex_import_orders", sa.Boolean(), nullable=False, server_default=sa.false(),
    ))
    op.add_column("customerpricelistconfig", sa.Column(
        "emex_auto_publish", sa.Boolean(), nullable=False, server_default=sa.false(),
    ))
    op.create_unique_constraint(
        "uq_customerpricelistconfig_emex_code", "customerpricelistconfig", ["emex_price_list_code"],
    )


def downgrade():
    op.drop_constraint(
        "uq_customerpricelistconfig_emex_code", "customerpricelistconfig", type_="unique",
    )
    op.drop_column("customerpricelistconfig", "emex_auto_publish")
    op.drop_column("customerpricelistconfig", "emex_import_orders")
    op.drop_column("customerpricelistconfig", "emex_price_list_code")
