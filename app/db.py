import os
from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, ForeignKey,
                        ForeignKeyConstraint, Identity, Index, MetaData, Numeric, String, Table,
                        UniqueConstraint, Uuid, create_engine, func)

metadata = MetaData()
accounts = Table(
    'accounts', metadata,
    Column('user_id', String(128), primary_key=True),
    Column('balance', Numeric(38, 0), nullable=False, server_default='0'),
    CheckConstraint('balance >= 0', name='nonnegative_balance'),
)
generations = Table(
    'generations', metadata,
    Column('id', Uuid, primary_key=True),
    Column('user_id', String(128), ForeignKey('accounts.user_id'), nullable=False),
    Column('status', String(7), nullable=False),
    Column('cost', BigInteger, nullable=False),
    Column('idempotency_key', String(128)),
    Column('created_at', DateTime(timezone=True), server_default=func.now(), nullable=False),
    Column('completed_at', DateTime(timezone=True)),
    UniqueConstraint('user_id', 'idempotency_key', name='unique_generation_request'),
    UniqueConstraint('id', 'user_id', name='unique_generation_owner'),
    CheckConstraint("status IN ('pending', 'done', 'failed')", name='valid_status'),
    CheckConstraint('cost > 0', name='positive_cost'),
    CheckConstraint("(status = 'pending') = (completed_at IS NULL)", name='valid_completion'),
)
operations = Table(
    'operations', metadata,
    Column('id', BigInteger, Identity(), primary_key=True),
    Column('user_id', String(128), ForeignKey('accounts.user_id'), nullable=False),
    Column('kind', String(6), nullable=False),
    Column('amount', BigInteger, nullable=False),
    Column('payment_id', String(128)),
    Column('generation_id', Uuid),
    Column('created_at', DateTime(timezone=True), server_default=func.now(), nullable=False),
    ForeignKeyConstraint(['generation_id', 'user_id'], ['generations.id', 'generations.user_id']),
    UniqueConstraint('payment_id', name='unique_payment'),
    UniqueConstraint('generation_id', 'kind', name='unique_generation_operation'),
    CheckConstraint("""(kind = 'topup' AND amount > 0 AND payment_id IS NOT NULL AND generation_id IS NULL)
    OR (kind = 'debit' AND amount < 0 AND payment_id IS NULL AND generation_id IS NOT NULL)
    OR (kind = 'refund' AND amount > 0 AND payment_id IS NULL AND generation_id IS NOT NULL)""", name='valid_operation'),
)
Index('operations_user_id_id_idx', operations.c.user_id, operations.c.id)


def make_engine(url: str | None = None):
    return create_engine(
        url or os.environ['DATABASE_URL'],
        isolation_level='READ COMMITTED', pool_pre_ping=True,
        pool_size=5, max_overflow=5, pool_timeout=5,
        hide_parameters=True,
        connect_args={'connect_timeout': 5, 'options': '-c statement_timeout=10000 -c lock_timeout=5000 -c idle_in_transaction_session_timeout=15000'},
    )


if __name__ == '__main__':
    engine = make_engine()
    try:
        metadata.create_all(engine)
    finally:
        engine.dispose()
