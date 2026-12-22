"""Ключи внешних API-сервисов

Revision ID: a8c3e5f1b274
Revises: d5a1f7c3b942
"""

import sqlalchemy as sa

from alembic import op

revision = "a8c3e5f1b274"
down_revision = "d5a1f7c3b942"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "apiservicesetting",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("service", sa.String(32), nullable=False),
        sa.Column("secret", sa.String(1024), nullable=False),
        sa.Column("contract_id", sa.String(64)),
        sa.Column("outlet_id", sa.String(64)),
        sa.Column("phone", sa.String(30)),
        sa.Column(
            "provider_id", sa.Integer(), sa.ForeignKey("provider.id", ondelete="SET NULL")
        ),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_apiservicesetting_service", "apiservicesetting", ["service"], unique=True
    )
    op.add_column("supplierorder", sa.Column("external_request_id", sa.String(64)))
    op.create_index(
        "ix_supplierorder_external_request_id", "supplierorder", ["external_request_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_supplierorder_external_request_id", "supplierorder")
    op.drop_column("supplierorder", "external_request_id")
    op.drop_table("apiservicesetting")
