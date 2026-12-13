"""Store the last generic inbox sync result per mailbox."""

import sqlalchemy as sa

from alembic import op

revision = "f8c0692d5a31"
down_revision = "d3a7f928b405"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index("ix_inboxemail_account_id_message_id", "inboxemail", ["email_account_id", "id"])
    op.create_table(
        "inboxsyncstatus",
        sa.Column("account_id", sa.Integer(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_success_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("stored_count", sa.Integer(), nullable=False),
        sa.Column("outcome", sa.String(16), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(["account_id"], ["emailaccount.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("account_id"),
    )


def downgrade():
    op.drop_table("inboxsyncstatus")
    op.drop_index("ix_inboxemail_account_id_message_id", table_name="inboxemail")
