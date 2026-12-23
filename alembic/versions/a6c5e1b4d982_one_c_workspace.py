"""Authenticated UNF web workspace browser sessions."""

import sqlalchemy as sa

from alembic import op

revision = "a6c5e1b4d982"
down_revision = "e8b4c2d6a913"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "one_c_workspace_session",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("app_user.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("login_hash", sa.String(64), nullable=False),
        sa.Column("ticket_hash", sa.String(64), nullable=False, unique=True),
        sa.Column("ticket_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True)),
        sa.Column("session_hash", sa.String(64), unique=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("target", sa.String(512), nullable=False),
    )
    op.create_index(
        "ix_one_c_workspace_session_login_hash", "one_c_workspace_session", ["login_hash"]
    )
    op.create_index(
        "ix_one_c_workspace_session_expires_at", "one_c_workspace_session", ["expires_at"]
    )


def downgrade():
    op.drop_table("one_c_workspace_session")
