"""Durable incremental collection checkpoints.
Revision ID: 0006
Revises: 0005
"""
import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "collection_cursors",
        sa.Column("channel_id", sa.BigInteger(), sa.ForeignKey("channels.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("linked_chat_id", sa.BigInteger(), nullable=False),
        sa.Column("profile_hash", sa.Text(), nullable=False),
        sa.Column("last_message_id", sa.BigInteger(), nullable=False),
    )


def downgrade():
    op.drop_table("collection_cursors")
