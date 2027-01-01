"""alert registrations

Revision ID: 5d1f0c7a92be
Revises: c3a8c3cb8716
Create Date: 2027-01-01 12:00:00.000000

"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = '5d1f0c7a92be'
down_revision: str | Sequence[str] | None = 'c3a8c3cb8716'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('alertinfo',
    sa.Column('user_id', sa.Integer(), nullable=False),
    sa.Column('type', sa.Enum('EMAIL', 'WEBHOOK', 'SMS', name='alerttype'), nullable=False),
    sa.Column('path', sa.String(), nullable=False),
    sa.ForeignKeyConstraint(['user_id'], ['Engineers.id'], ),
    sa.PrimaryKeyConstraint('user_id', 'type', 'path')
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table('alertinfo')
    # Postgres keeps the enum type when its table is dropped; upgrading again would fail.
    sa.Enum(name='alerttype').drop(op.get_bind(), checkfirst=True)
