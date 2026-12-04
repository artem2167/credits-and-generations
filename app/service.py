from datetime import timedelta
from uuid import UUID, uuid4
from sqlalchemy import insert, select, update, func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine
from app.db import accounts, generations, operations
from app.schemas import Topup

COST = 10


class DomainError(Exception):
    def __init__(self, status: int, detail: str):
        self.status = status
        self.detail = detail
        super().__init__(detail)


class CreditsService:
    def __init__(self, engine: Engine):
        self.engine = engine

    def topup(self, data: Topup):
        with self.engine.begin() as conn:
            conn.execute(pg_insert(accounts).values(user_id=data.user_id).on_conflict_do_nothing(index_elements=[accounts.c.user_id]))
            # Serialize writes for one account. All ledger mutations share its transaction.
            conn.execute(select(accounts.c.user_id).where(accounts.c.user_id == data.user_id).with_for_update()).one()
            inserted = conn.execute(
                pg_insert(operations).values(user_id=data.user_id, kind='topup', amount=data.amount, payment_id=data.payment_id)
                .on_conflict_do_nothing(index_elements=[operations.c.payment_id]).returning(operations.c.id)
            ).scalar_one_or_none()
            if inserted is None:
                # READ COMMITTED: a new statement sees the committed winner of ON CONFLICT.
                existing = conn.execute(select(operations.c.user_id, operations.c.amount).where(operations.c.payment_id == data.payment_id)).one()
                if existing.user_id != data.user_id or existing.amount != data.amount:
                    raise DomainError(409, 'payment_id already used with different data')
            else:
                conn.execute(update(accounts).where(accounts.c.user_id == data.user_id).values(balance=accounts.c.balance + data.amount))
        return data.model_dump()

    def create(self, user_id: str, key: str | None):
        with self.engine.begin() as conn:
            account = conn.execute(select(accounts.c.user_id).where(accounts.c.user_id == user_id).with_for_update()).scalar_one_or_none()
            if account is None:
                raise DomainError(402, 'insufficient credits')
            if key is not None:
                previous = conn.execute(select(generations).where(generations.c.user_id == user_id, generations.c.idempotency_key == key)).mappings().one_or_none()
                if previous is not None:
                    return dict(previous)
            debited = conn.execute(update(accounts).where(accounts.c.user_id == user_id, accounts.c.balance >= COST).values(balance=accounts.c.balance - COST).returning(accounts.c.balance)).scalar_one_or_none()
            if debited is None:
                raise DomainError(402, 'insufficient credits')
            result = conn.execute(insert(generations).values(id=uuid4(), user_id=user_id, status='pending', cost=COST, idempotency_key=key).returning(*generations.c)).mappings().one()
            conn.execute(insert(operations).values(user_id=user_id, kind='debit', amount=-COST, generation_id=result['id']))
            return dict(result)

    def complete(self, generation_id: UUID, ok: bool):
        target = 'done' if ok else 'failed'
        with self.engine.begin() as conn:
            current = conn.execute(select(generations).where(generations.c.id == generation_id).with_for_update()).mappings().one_or_none()
            if current is None:
                raise DomainError(404, 'generation not found')
            if current['status'] == target:
                return dict(current)
            if current['status'] != 'pending':
                raise DomainError(409, 'generation already completed with a different result')
            if not ok:
                # Lock order: existing generation -> account. create never locks an existing generation.
                conn.execute(update(accounts).where(accounts.c.user_id == current['user_id']).values(balance=accounts.c.balance + current['cost']))
                conn.execute(insert(operations).values(user_id=current['user_id'], kind='refund', amount=current['cost'], generation_id=generation_id))
            result = conn.execute(update(generations).where(generations.c.id == generation_id).values(status=target, completed_at=func.now()).returning(*generations.c)).mappings().one()
            return dict(result)

    def expire_pending(self, older_than: timedelta, limit: int = 100) -> int:
        """Fail generations stuck in pending longer than `older_than` and refund their credits.

        Each one goes through complete(ok=False) in its own transaction, so it gets the same
        row lock and the same refund-once guarantee. If the provider finishes the task at the
        same moment, the first committed result wins and the other side gets 409.
        """
        with self.engine.connect() as conn:
            stale = conn.execute(
                select(generations.c.id)
                .where(generations.c.status == 'pending', generations.c.created_at < func.now() - older_than)
                .order_by(generations.c.created_at).limit(limit)
            ).scalars().all()
        expired = 0
        for generation_id in stale:
            try:
                self.complete(generation_id, ok=False)
                expired += 1
            except DomainError:
                pass  # 409: the provider completed it with ok=true in the meantime
        return expired

    def balance(self, user_id: str):
        # One SQL statement = one MVCC snapshot, even under READ COMMITTED.
        cols = [operations.c[name] for name in ('id', 'kind', 'amount', 'payment_id', 'generation_id', 'created_at')]
        stmt = select(accounts.c.balance, *cols).select_from(accounts.outerjoin(operations, accounts.c.user_id == operations.c.user_id)).where(accounts.c.user_id == user_id).order_by(operations.c.id)
        with self.engine.connect() as conn:
            rows = conn.execute(stmt).mappings().all()
        return {'user_id': user_id, 'balance': int(rows[0]['balance']) if rows else 0,
                'operations': [{c.name: r[c.name] for c in cols} for r in rows if r['id'] is not None]}
