"""Яндекс Маркет: фото товара для листа сборки

Revision ID: d7a3c1f9e246
Revises: c4e9a2b7d815
"""

import sqlalchemy as sa

from alembic import op

revision = "d7a3c1f9e246"
down_revision = "c4e9a2b7d815"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("yandex_offers", sa.Column("image", sa.String(1000)))


def downgrade():
    op.drop_column("yandex_offers", "image")
