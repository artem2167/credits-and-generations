from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, insert, select, text, update
from app.db import accounts, generations, operations
from app.main import create_app

pytestmark = pytest.mark.postgres


def topup(c, amount=10, payment='p1', user='u'):
    return c.post('/topup', json={'user_id': user, 'payment_id': payment, 'amount': amount})


def create(c, user='u', key=None):
    return c.post('/generations', json={'user_id': user}, headers={'Idempotency-Key': key} if key else {})


def complete(c, gid, ok):
    return c.post(f'/generations/{gid}/complete', json={'ok': ok})


def state(c, user='u'):
    response = c.get('/balance', params={'user_id': user})
    assert response.status_code == 200
    data = response.json()
    assert data['balance'] == sum(op['amount'] for op in data['operations'])
    return data


def count_generations(engine):
    with engine.connect() as conn:
        return conn.scalar(select(func.count()).select_from(generations))


def lock_account(user='u'):
    return lambda conn: conn.execute(select(accounts.c.user_id).where(accounts.c.user_id == user).with_for_update()).one()


def lock_generation(gid):
    return lambda conn: conn.execute(select(generations.c.id).where(generations.c.id == gid).with_for_update()).one()


def contended(pg, lock, calls):
    """Run HTTP calls in parallel so that they are guaranteed to overlap inside PostgreSQL.

    A separate transaction takes `lock` first. It is released (rolled back) only after
    every call is observed in pg_stat_activity waiting on a lock. Without this, fast
    requests usually run one after another and a race test passes even on broken code.
    """
    _, engine, admin, schema = pg
    assert len(calls) <= 8, 'engine pool is 5+5 connections, one is the holder'
    barrier = Barrier(len(calls) + 1)

    def invoke(call):
        barrier.wait(timeout=5)
        return call()

    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        with engine.connect() as holder:
            tx = holder.begin()
            lock(holder)
            futures = [pool.submit(invoke, call) for call in calls]
            barrier.wait(timeout=5)
            deadline = monotonic() + 3.5  # below the DB lock_timeout of 5 s
            waiting = 0
            while monotonic() < deadline:
                with admin.connect() as observer:
                    waiting = observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE application_name = :name AND wait_event_type = 'Lock'"), {'name': schema})
                if waiting >= len(calls):
                    break
                sleep(0.025)
            tx.rollback()
        responses = [f.result(timeout=15) for f in futures]
    assert waiting >= len(calls), f'only {waiting} of {len(calls)} requests were waiting on a DB lock'
    return responses


# --- The four scenarios required by the spec -------------------------------------------------

def test_insufficient_credits(pg):
    c, engine, *_ = pg
    assert create(c).status_code == 402
    assert state(c)['balance'] == 0
    assert topup(c, 9).status_code == 200
    assert create(c).status_code == 402
    assert state(c)['balance'] == 9
    assert count_generations(engine) == 0


def test_duplicate_payment(pg):
    c, *_ = pg
    a, b = topup(c, 30), topup(c, 30)
    assert a.status_code == b.status_code == 200
    assert a.json() == b.json()
    assert state(c)['balance'] == 30
    assert len(state(c)['operations']) == 1
    assert topup(c, 31).status_code == 409
    assert topup(c, 30, user='other').status_code == 409
    assert state(c, 'other')['balance'] == 0


def test_refund_on_failure(pg):
    c, *_ = pg
    assert topup(c, 20).status_code == 200
    r = create(c)
    assert r.status_code == 201 and r.json()['status'] == 'pending'
    assert state(c)['balance'] == 10
    assert complete(c, r.json()['id'], False).json()['status'] == 'failed'
    data = state(c)
    assert data['balance'] == 20
    assert [(o['kind'], o['amount']) for o in data['operations']] == [('topup', 20), ('debit', -10), ('refund', 10)]


@pytest.mark.parametrize('ok', [True, False])
def test_repeat_complete(pg, ok):
    c, *_ = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    a, b = complete(c, gid, ok), complete(c, gid, ok)
    assert a.status_code == b.status_code == 200
    assert a.json() == b.json()
    assert complete(c, gid, not ok).status_code == 409
    data = state(c)
    assert data['balance'] == (0 if ok else 10)
    assert sum(o['kind'] == 'refund' for o in data['operations']) == (0 if ok else 1)


def test_unknown_generation(pg):
    c, *_ = pg
    assert complete(c, uuid4(), True).status_code == 404
    assert complete(c, '123', True).status_code == 404


# --- Races, each forced to overlap inside PostgreSQL -----------------------------------------

def test_parallel_debit(pg):
    """Spec: two simultaneous debits with balance 10 -> exactly one succeeds."""
    c, engine, *_ = pg
    assert topup(c).status_code == 200
    responses = contended(pg, lock_account(), [lambda: create(c)] * 2)
    assert sorted(r.status_code for r in responses) == [201, 402]
    assert count_generations(engine) == 1
    data = state(c)
    assert data['balance'] == 0
    assert sum(o['kind'] == 'debit' for o in data['operations']) == 1


def test_parallel_debit_many(pg):
    c, engine, *_ = pg
    assert topup(c, 30).status_code == 200
    responses = contended(pg, lock_account(), [lambda: create(c)] * 8)
    assert sorted(r.status_code for r in responses) == [201] * 3 + [402] * 5
    assert count_generations(engine) == 3
    assert state(c)['balance'] == 0


def test_parallel_first_topups_of_new_user(pg):
    """Account row is created on the first top-up; several first top-ups race for it."""
    c, *_ = pg
    # The holder inserts the account row without committing, so every request waits on it;
    # rollback then makes one of the requests create the row while the others wait for it.
    hold_new_row = lambda conn: conn.execute(insert(accounts).values(user_id='u'))
    responses = contended(pg, hold_new_row, [lambda i=i: topup(c, i, payment=f'p{i}') for i in range(1, 7)])
    assert all(r.status_code == 200 for r in responses)
    data = state(c)
    assert data['balance'] == sum(range(1, 7))
    assert len(data['operations']) == 6


def test_parallel_same_payment(pg):
    c, *_ = pg
    assert topup(c, 1, payment='p0').status_code == 200  # account must exist to be locked
    responses = contended(pg, lock_account(), [lambda: topup(c, 20)] * 6)
    assert all(r.status_code == 200 for r in responses)
    data = state(c)
    assert data['balance'] == 21
    assert len(data['operations']) == 2


def test_parallel_payment_conflicting_users(pg):
    c, engine, *_ = pg
    assert topup(c, 1, payment='pa', user='a').status_code == 200
    assert topup(c, 1, payment='pb', user='b').status_code == 200

    def lock_both(conn):
        lock_account('a')(conn)
        lock_account('b')(conn)

    responses = contended(pg, lock_both, [lambda: topup(c, user='a'), lambda: topup(c, user='b')])
    assert sorted(r.status_code for r in responses) == [200, 409]
    assert state(c, 'a')['balance'] + state(c, 'b')['balance'] == 12


def test_parallel_refund(pg):
    c, *_ = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    responses = contended(pg, lock_generation(gid), [lambda: complete(c, gid, False)] * 6)
    assert all(r.status_code == 200 for r in responses)
    data = state(c)
    assert data['balance'] == 10
    assert sum(o['kind'] == 'refund' for o in data['operations']) == 1


def test_parallel_conflicting_complete(pg):
    c, *_ = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    responses = contended(pg, lock_generation(gid), [lambda: complete(c, gid, True), lambda: complete(c, gid, False)])
    assert sorted(r.status_code for r in responses) == [200, 409]
    winner = next(r for r in responses if r.status_code == 200).json()['status']
    assert state(c)['balance'] == (10 if winner == 'failed' else 0)


def test_refund_and_debit_concurrent(pg):
    c, engine, *_ = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    refund, debit = contended(pg, lock_account(), [lambda: complete(c, gid, False), lambda: create(c)])
    assert refund.status_code == 200
    assert debit.status_code in (201, 402)
    assert state(c)['balance'] == (0 if debit.status_code == 201 else 10)
    assert count_generations(engine) == (2 if debit.status_code == 201 else 1)
    assert engine.pool.checkedout() == 0


def test_parallel_same_generation_key(pg):
    c, engine, *_ = pg
    assert topup(c, 100).status_code == 200
    responses = contended(pg, lock_account(), [lambda: create(c, key='same')] * 6)
    assert all(r.status_code == 201 for r in responses)
    assert len({r.json()['id'] for r in responses}) == 1
    assert count_generations(engine) == 1
    assert state(c)['balance'] == 90


def test_lock_timeout_is_503_and_rolls_back(pg):
    """A request stuck behind a lock gives up after lock_timeout (5 s) with 503, not 500."""
    c, engine, *_ = pg
    assert topup(c).status_code == 200
    with engine.begin() as holder:
        lock_account()(holder)
        started = monotonic()
        r = create(c)
        elapsed = monotonic() - started
    assert r.status_code == 503 and r.headers['Retry-After'] == '1'
    assert 4 < elapsed < 9
    assert count_generations(engine) == 0
    assert state(c)['balance'] == 10


# --- Idempotency of generation creation -------------------------------------------------------

def test_create_retry_after_lost_response(pg):
    c, engine, *_ = pg
    assert topup(c).status_code == 200
    first = create(c, key='request-1')  # imagine response lost after COMMIT
    retry = create(c, key='request-1')
    assert first.status_code == retry.status_code == 201
    assert first.json()['id'] == retry.json()['id']
    assert count_generations(engine) == 1
    assert state(c)['balance'] == 0
    assert complete(c, first.json()['id'], False).status_code == 200
    assert create(c, key='request-1').json()['status'] == 'failed'
    assert create(c, key='request-2').status_code == 201


def test_without_key_each_call_is_new(pg):
    c, *_ = pg
    assert topup(c, 20).status_code == 200
    a, b = create(c), create(c)
    assert a.status_code == b.status_code == 201
    assert a.json()['id'] != b.json()['id']
    assert state(c)['balance'] == 0


# --- Provider never answers: stale pending generations expire with a refund -------------------

HOUR = timedelta(hours=1)


def age(engine, gid, by=timedelta(hours=2)):
    with engine.begin() as conn:
        conn.execute(update(generations).where(generations.c.id == gid).values(created_at=func.now() - by))


def generation_status(engine, gid):
    with engine.connect() as conn:
        return conn.scalar(select(generations.c.status).where(generations.c.id == gid))


def test_stale_pending_expires_with_refund(pg):
    c, engine, *_ = pg
    svc = c.app.state.service
    assert topup(c, 20).status_code == 200
    stale, fresh = create(c).json()['id'], create(c).json()['id']
    age(engine, stale)
    assert svc.expire_pending(HOUR) == 1
    assert generation_status(engine, stale) == 'failed'
    assert generation_status(engine, fresh) == 'pending'
    assert state(c)['balance'] == 10
    # A late provider answer: ok=true conflicts with the final result, ok=false changes nothing.
    assert complete(c, stale, True).status_code == 409
    assert complete(c, stale, False).status_code == 200
    assert svc.expire_pending(HOUR) == 0
    data = state(c)
    assert data['balance'] == 10
    assert sum(o['kind'] == 'refund' for o in data['operations']) == 1


def test_expiry_races_with_provider_answer(pg):
    c, engine, *_ = pg
    svc = c.app.state.service
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    age(engine, gid)
    provider, expired = contended(pg, lock_generation(gid), [lambda: complete(c, gid, True), lambda: svc.expire_pending(HOUR)])
    final = generation_status(engine, gid)
    if provider.status_code == 200:  # provider committed first
        assert (final, expired, state(c)['balance']) == ('done', 0, 0)
    else:                            # expiry committed first, provider gets 409
        assert provider.status_code == 409
        assert (final, expired, state(c)['balance']) == ('failed', 1, 10)
    assert sum(o['kind'] == 'refund' for o in state(c)['operations']) == (1 if final == 'failed' else 0)


def test_expiry_loop_runs_in_background(pg):
    _, engine, *_ = pg
    app = create_app(engine, expire_every=0.05, pending_timeout=timedelta(0))
    with TestClient(app) as c:
        assert topup(c).status_code == 200
        gid = create(c).json()['id']
        deadline = monotonic() + 5
        while generation_status(engine, gid) == 'pending' and monotonic() < deadline:
            sleep(0.05)
        assert generation_status(engine, gid) == 'failed'
        assert state(c)['balance'] == 10


# --- Atomicity: a failure in the middle rolls everything back ---------------------------------

def install_failure_trigger(engine, schema, kind):
    # schema generated internally from UUID, kind from hard-coded test constants.
    with engine.begin() as conn:
        conn.execute(text(f"""CREATE FUNCTION {schema}.fail_operation() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.kind = '{kind}' THEN RAISE EXCEPTION 'injected failure'; END IF; RETURN NEW; END; $$"""))
        conn.execute(text(f'CREATE TRIGGER fail_operation BEFORE INSERT ON {schema}.operations FOR EACH ROW EXECUTE FUNCTION {schema}.fail_operation()'))


def test_atomic_debit_rollback(pg):
    c, engine, _, schema = pg
    assert topup(c).status_code == 200
    install_failure_trigger(engine, schema, 'debit')
    assert create(c).status_code == 500
    assert count_generations(engine) == 0
    assert state(c)['balance'] == 10
    assert len(state(c)['operations']) == 1


def test_atomic_refund_rollback(pg):
    c, engine, _, schema = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    install_failure_trigger(engine, schema, 'refund')
    assert complete(c, gid, False).status_code == 500
    assert state(c)['balance'] == 0
    with engine.connect() as conn:
        assert conn.scalar(select(generations.c.status)) == 'pending'
    assert complete(c, gid, True).status_code == 200


def test_topup_rollback_when_balance_update_fails(pg):
    c, engine, _, schema = pg
    with engine.begin() as conn:
        conn.execute(text(f"""CREATE FUNCTION {schema}.fail_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected failure'; END; $$"""))
        conn.execute(text(f'CREATE TRIGGER fail_update BEFORE UPDATE ON {schema}.accounts FOR EACH ROW EXECUTE FUNCTION {schema}.fail_update()'))
    assert topup(c).status_code == 500
    assert state(c)['balance'] == 0
    with engine.connect() as conn:
        assert conn.scalar(select(func.count()).select_from(operations)) == 0
        assert conn.scalar(select(func.count()).select_from(accounts)) == 0
    with engine.begin() as conn:
        conn.execute(text(f'DROP TRIGGER fail_update ON {schema}.accounts'))
    assert topup(c).status_code == 200
    assert state(c)['balance'] == 10


def test_connections_returned_after_errors(pg):
    c, engine, *_ = pg
    assert topup(c).status_code == 200
    gid = create(c).json()['id']
    assert complete(c, gid, True).status_code == 200
    for _ in range(12):
        assert create(c).status_code == 402
        assert complete(c, gid, False).status_code == 409
        assert topup(c, 11).status_code == 409
        assert engine.pool.checkedout() == 0
    assert state(c)['balance'] == 0
