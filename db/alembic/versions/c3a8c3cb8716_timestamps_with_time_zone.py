"""timestamps with time zone

Converts every timestamp column to timestamptz. Existing values were written as
naive UTC (datetime.now() in a UTC container), so they are read AT TIME ZONE 'UTC'.

Revision ID: c3a8c3cb8716
Revises: baf32ffbe995
Create Date: 2026-12-20 01:59:46.192418

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'c3a8c3cb8716'
down_revision: Union[str, Sequence[str], None] = 'baf32ffbe995'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (table, column, nullable)
COLUMNS = [
    ("Engineers", "signup_ts", False),
    ("Systems", "created_ts", False),
    ("Outbox", "created_ts", False),
    ("Outbox", "published_ts", True),
]


def upgrade() -> None:
    """Upgrade schema: timestamp -> timestamptz, interpreting stored values as UTC."""
    for table, column, nullable in COLUMNS:
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.alter_column(
                column,
                existing_type=postgresql.TIMESTAMP(),
                type_=sa.DateTime(timezone=True),
                existing_nullable=nullable,
                postgresql_using=f'"{column}" AT TIME ZONE \'UTC\'',
            )


def downgrade() -> None:
    """Downgrade schema: timestamptz -> timestamp, keeping the UTC wall time."""
    for table, column, nullable in reversed(COLUMNS):
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.alter_column(
                column,
                existing_type=sa.DateTime(timezone=True),
                type_=postgresql.TIMESTAMP(),
                existing_nullable=nullable,
                postgresql_using=f'"{column}" AT TIME ZONE \'UTC\'',
            )
