import pytest
from fastapi.testclient import TestClient
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable
from app.main import create_app
from app.db import accounts, generations, operations


@pytest.fixture
def client():
    # No database calls may occur for invalid inputs. This is not a DB substitute.
    with TestClient(create_app(engine=object())) as c:
        yield c


@pytest.mark.parametrize('amount', [0, -1, True, 1.5, '10', 2**63])
def test_invalid_amount(client, amount):
    assert client.post('/topup', json={'user_id': 'u', 'payment_id': 'p', 'amount': amount}).status_code == 422


@pytest.mark.parametrize('value', ['', ' ', 'a\x00b', True, 'x'*129])
def test_invalid_identifier(client, value):
    assert client.post('/generations', json={'user_id': value}).status_code == 422


@pytest.mark.parametrize('ok', ['false', 0, 1, None])
def test_strict_boolean(client, ok):
    assert client.post('/generations/00000000-0000-0000-0000-000000000001/complete', json={'ok': ok}).status_code == 422


def test_invalid_idempotency_header(client):
    assert client.post('/generations', json={'user_id': 'u'}, headers={'Idempotency-Key': 'x'*129}).status_code == 422


@pytest.mark.parametrize('gid', ['not-a-uuid', '123', '0'])
def test_malformed_generation_id_is_404(client, gid):
    # No DB call happens (engine is a dummy object): such an id can never exist.
    assert client.post(f'/generations/{gid}/complete', json={'ok': True}).status_code == 404


def test_invalid_query(client):
    assert client.get('/balance', params={'user_id': ' '}).status_code == 422


def test_openapi(client):
    schema = client.get('/openapi.json').json()
    assert set(schema['paths']) == {'/topup', '/generations', '/generations/{id}/complete', '/balance'}
    assert any(p['name'] == 'idempotency-key' for p in schema['paths']['/generations']['post']['parameters'])


def test_ddl_compiles_for_postgres():
    sql = '\n'.join(str(CreateTable(t).compile(dialect=postgresql.dialect())) for t in (accounts, generations, operations))
    assert 'CHECK (balance >= 0)' in sql
    assert 'UNIQUE (payment_id)' in sql
    assert 'UNIQUE (generation_id, kind)' in sql


def test_validation_does_not_echo_input(client):
    r = client.post('/topup', json={'user_id': 'u', 'payment_id': 'p', 'amount': 'secret-token'})
    assert r.status_code == 422
    assert 'secret-token' not in r.text
    assert 'input' not in r.json()['detail'][0]
