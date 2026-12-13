"""Track IMAP UID progress by folder and allow priority inbox polling."""

import sqlalchemy as sa

from alembic import op

revision = "a920b385ed47"
down_revision = "f8c0692d5a31"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "emailaccount", sa.Column("inbox_priority", sa.Boolean(), server_default=sa.false(),
                                  nullable=False),
    )
    op.add_column("inboxemail", sa.Column("imap_uidvalidity", sa.BigInteger(), nullable=True))
    op.create_table(
        "inboxfoldercursor",
        sa.Column("account_id", sa.Integer(), nullable=False),
        sa.Column("folder", sa.String(255), nullable=False),
        sa.Column("uidvalidity", sa.BigInteger(), nullable=False),
        sa.Column("last_uid", sa.BigInteger(), nullable=True),
        sa.Column("accept_legacy", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(["account_id"], ["emailaccount.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("account_id", "folder"),
    )


def downgrade():
    op.drop_table("inboxfoldercursor")
    op.drop_column("inboxemail", "imap_uidvalidity")
    op.drop_column("emailaccount", "inbox_priority")
