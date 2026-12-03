"""PostgreSQL schema. Alembic owns the DDL; these models are its source."""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    DateTime,
    CheckConstraint,
    ForeignKey,
    Identity,
    Index,
    MetaData,
    PrimaryKeyConstraint,
    Text,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Stable constraint names, so migrations can refer to them.
NAMING_CONVENTION = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class Channel(Base):
    __tablename__ = "channels"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    username: Mapped[str] = mapped_column(Text, unique=True)
    telegram_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    # Comments live in the channel's discussion chat, not in the channel.
    linked_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class RawTelegramMessage(Base):
    """Original channel posts and discussion messages, identified by actual chat."""
    __tablename__ = "raw_telegram_messages"
    __table_args__ = (
        PrimaryKeyConstraint("chat_id", "message_id"),
        Index("ix_raw_telegram_messages_sender_user_id_date", "sender_user_id", "date"),
        Index("ix_raw_telegram_messages_channel_id_date", "channel_id", "date"),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger)
    message_id: Mapped[int] = mapped_column(BigInteger)
    channel_id: Mapped[int] = mapped_column(ForeignKey("channels.id"))
    source: Mapped[str] = mapped_column(Text)
    sender_user_id: Mapped[int | None] = mapped_column(BigInteger)
    sender_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    text: Mapped[str | None] = mapped_column(Text)
    reply_to_message_id: Mapped[int | None] = mapped_column(BigInteger)
    media_type: Mapped[str | None] = mapped_column(Text)
    service_type: Mapped[str | None] = mapped_column(Text)


class RawCollectionCursor(Base):
    __tablename__ = "raw_collection_cursors"
    __table_args__ = (
        CheckConstraint(
            "(scan_high_id IS NULL AND scan_offset_id IS NULL) OR "
            "(scan_high_id IS NOT NULL AND scan_offset_id IS NOT NULL AND "
            "scan_high_id >= scan_offset_id AND scan_offset_id > last_message_id)",
            name="ck_raw_collection_cursors_scan",
        ),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    last_message_id: Mapped[int] = mapped_column(BigInteger)
    scan_high_id: Mapped[int | None] = mapped_column(BigInteger)
    scan_offset_id: Mapped[int | None] = mapped_column(BigInteger)
