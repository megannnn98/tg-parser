"""Persist in-progress history scan positions without resetting existing data.

Revision ID: 0009
Revises: 0008
"""
import sqlalchemy as sa
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("raw_collection_cursors", sa.Column("scan_high_id", sa.BigInteger()))
    op.add_column("raw_collection_cursors", sa.Column("scan_offset_id", sa.BigInteger()))
    op.create_check_constraint(
        "ck_raw_collection_cursors_scan", "raw_collection_cursors",
        "(scan_high_id IS NULL AND scan_offset_id IS NULL) OR "
        "(scan_high_id IS NOT NULL AND scan_offset_id IS NOT NULL AND "
        "scan_high_id >= scan_offset_id AND scan_offset_id > last_message_id)",
    )


def downgrade():
    op.drop_constraint("ck_raw_collection_cursors_scan", "raw_collection_cursors", type_="check")
    op.drop_column("raw_collection_cursors", "scan_offset_id")
    op.drop_column("raw_collection_cursors", "scan_high_id")
