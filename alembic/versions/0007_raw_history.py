"""Independent raw Telegram history storage, without author filters.

Revision ID: 0007
Revises: 0006
"""
import sqlalchemy as sa
from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "raw_telegram_messages",
        sa.Column("chat_id", sa.BigInteger(), primary_key=True),
        sa.Column("message_id", sa.BigInteger(), primary_key=True),
        sa.Column("channel_id", sa.BigInteger(), sa.ForeignKey("channels.id"), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("sender_user_id", sa.BigInteger()),
        sa.Column("sender_chat_id", sa.BigInteger()),
        sa.Column("date", sa.DateTime(timezone=True)),
        sa.Column("text", sa.Text()),
        sa.Column("reply_to_message_id", sa.BigInteger()),
        sa.Column("media_type", sa.Text()),
        sa.Column("service_type", sa.Text()),
    )
    op.create_index("ix_raw_telegram_messages_sender_user_id_date", "raw_telegram_messages", ["sender_user_id", "date"])
    op.create_index("ix_raw_telegram_messages_channel_id_date", "raw_telegram_messages", ["channel_id", "date"])
    op.create_table(
        "raw_collection_cursors",
        sa.Column("chat_id", sa.BigInteger(), primary_key=True),
        sa.Column("last_message_id", sa.BigInteger(), nullable=False),
    )


def downgrade():
    op.drop_table("raw_collection_cursors")
    op.drop_table("raw_telegram_messages")
