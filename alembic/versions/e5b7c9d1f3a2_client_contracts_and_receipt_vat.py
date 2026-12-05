"""Client contracts (supplier/customer) and VAT/contract on supplier receipts."""

import sqlalchemy as sa

from alembic import op

revision = "e5b7c9d1f3a2"
down_revision = "d3a85f0c1e72"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "clientcontract",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "client_id",
            sa.Integer(),
            sa.ForeignKey("client.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("role", sa.String(16), nullable=False, server_default="supplier"),
        sa.Column("number", sa.String(100), nullable=False),
        sa.Column("contract_date", sa.Date(), nullable=True),
        sa.Column("name", sa.String(255), nullable=True),
        sa.Column("vat_rate", sa.DECIMAL(7, 3), nullable=True),
        sa.Column("prices_include_vat", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("currency", sa.String(8), nullable=False, server_default="RUB"),
        sa.Column("valid_until", sa.Date(), nullable=True),
        sa.Column("is_main", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("one_c_guid", sa.String(36), nullable=True),
        sa.Column("comment", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_clientcontract_client_id", "clientcontract", ["client_id"])
    op.create_index("ix_clientcontract_role", "clientcontract", ["role"])
    op.create_index("ix_clientcontract_client_number", "clientcontract", ["client_id", "number"])

    op.add_column(
        "supplierreceipt",
        sa.Column(
            "contract_id",
            sa.Integer(),
            sa.ForeignKey("clientcontract.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.add_column("supplierreceipt", sa.Column("vat_rate", sa.DECIMAL(7, 3), nullable=True))
    op.create_index("ix_supplierreceipt_contract_id", "supplierreceipt", ["contract_id"])

    # Переносим существующие «основные договоры» из карточек контрагентов.
    op.execute(
        """
        INSERT INTO clientcontract
            (client_id, role, number, contract_date, name, vat_rate, is_main,
             is_active, one_c_guid, created_at, updated_at)
        SELECT id, 'supplier', one_c_contract_number, one_c_contract_date,
               one_c_contract_name, vat_rate, true, true, one_c_contract_guid,
               now(), now()
        FROM provider
        WHERE one_c_contract_number IS NOT NULL AND one_c_contract_number <> ''
        """
    )
    op.execute(
        """
        INSERT INTO clientcontract
            (client_id, role, number, contract_date, name, vat_rate, is_main,
             is_active, one_c_guid, created_at, updated_at)
        SELECT id, 'customer', one_c_contract_number, one_c_contract_date,
               one_c_contract_name, vat_rate, true, true, one_c_contract_guid,
               now(), now()
        FROM customer
        WHERE one_c_contract_number IS NOT NULL AND one_c_contract_number <> ''
        """
    )


def downgrade():
    op.drop_index("ix_supplierreceipt_contract_id", table_name="supplierreceipt")
    op.drop_column("supplierreceipt", "vat_rate")
    op.drop_column("supplierreceipt", "contract_id")
    op.drop_table("clientcontract")
