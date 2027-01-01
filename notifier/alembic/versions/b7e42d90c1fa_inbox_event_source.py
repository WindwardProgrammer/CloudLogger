"""inbox event source

An inbox event is now identified by its source (the service that sent it) plus its id
there, because ids from two services can be equal. The inbox's own id becomes one the
database assigns. Existing rows keep their id, so deliveries still point to them.

Revision ID: b7e42d90c1fa
Revises: 846eff13586b
Create Date: 2027-01-01 18:00:00.000000

"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = 'b7e42d90c1fa'
down_revision: str | Sequence[str] | None = '846eff13586b'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _is_postgres() -> bool:
    return op.get_context().dialect.name == 'postgresql'


def upgrade() -> None:
    """Upgrade schema. Existing events had no source: they become 'unknown', which is also
    what the consumer uses for messages without a source header."""
    with op.batch_alter_table('Inbox', schema=None) as batch_op:
        batch_op.add_column(sa.Column('source', sa.String(), nullable=False, server_default='unknown'))
        batch_op.add_column(sa.Column('source_id', sa.BigInteger(), nullable=True))

    op.execute('UPDATE "Inbox" SET source_id = id')

    with op.batch_alter_table('Inbox', schema=None) as batch_op:
        batch_op.alter_column('source', existing_type=sa.String(), existing_nullable=False, server_default=None)
        batch_op.alter_column('source_id', existing_type=sa.BigInteger(), nullable=False)
        batch_op.create_unique_constraint('uq_inbox_source_source_id', ['source', 'source_id'])

    if _is_postgres():  # SQLite assigns ids to an integer primary key already
        op.execute('CREATE SEQUENCE "Inbox_id_seq" AS integer OWNED BY "Inbox".id')
        op.execute('SELECT setval(\'"Inbox_id_seq"\', GREATEST(COALESCE(MAX(id), 0) + 1, 1), false) FROM "Inbox"')
        op.execute('ALTER TABLE "Inbox" ALTER COLUMN id SET DEFAULT nextval(\'"Inbox_id_seq"\')')


def downgrade() -> None:
    """Downgrade schema. Rows keep the ids the database assigned, which the older consumer
    takes for the senders' ids: it can then drop new events whose id is already in use."""
    if _is_postgres():
        op.execute('ALTER TABLE "Inbox" ALTER COLUMN id DROP DEFAULT')
        op.execute('DROP SEQUENCE "Inbox_id_seq"')

    with op.batch_alter_table('Inbox', schema=None) as batch_op:
        batch_op.drop_constraint('uq_inbox_source_source_id', type_='unique')
        batch_op.drop_column('source_id')
        batch_op.drop_column('source')
