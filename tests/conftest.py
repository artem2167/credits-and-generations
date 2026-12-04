import os
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateSchema, DropSchema
from app.db import make_engine, metadata
from app.main import create_app


@pytest.fixture
def pg():
    url = os.getenv('TEST_DATABASE_URL')
    if not url:
        # Fail, never skip: a green run without PostgreSQL would prove nothing about races.
        pytest.fail('TEST_DATABASE_URL is not set. Run `docker compose --profile test run --build --rm tests`, '
                    'or deselect DB tests explicitly with -m "not postgres".')
    parsed = make_url(url)
    assert parsed.drivername == 'postgresql+psycopg', 'Use real PostgreSQL with psycopg (never SQLite)'
    schema = 'test_' + uuid4().hex
    admin = make_engine(url)
    raw = None
    created = False
    try:
        with admin.begin() as conn:
            assert 'PostgreSQL' in conn.scalar(text('SELECT version()'))
            conn.execute(CreateSchema(schema))
        created = True
        raw = make_engine(parsed.update_query_dict({'application_name': schema}))
        engine = raw.execution_options(schema_translate_map={None: schema})
        metadata.create_all(engine)
        with TestClient(create_app(engine)) as client:
            yield client, engine, admin, schema
    finally:
        if raw is not None:
            raw.dispose()
        try:
            if created:
                with admin.begin() as conn:
                    conn.execute(DropSchema(schema, cascade=True))
        finally:
            admin.dispose()
