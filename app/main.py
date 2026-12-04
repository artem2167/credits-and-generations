from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from typing import Annotated
from uuid import UUID
import asyncio
import logging
import os

from fastapi import Depends, FastAPI, Header, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError, OperationalError, TimeoutError as PoolTimeout
from app.db import make_engine
from app.schemas import Balance, Complete, CreateGeneration, Generation, Identifier, PaymentReceipt, Topup
from app.service import CreditsService, DomainError

log = logging.getLogger(__name__)


async def expire_loop(svc: CreditsService, every: float, pending_timeout: timedelta):
    """If the provider never answers, the credits must not stay frozen forever."""
    while True:
        await asyncio.sleep(every)
        try:
            expired = await run_in_threadpool(svc.expire_pending, pending_timeout)
            if expired:
                log.info('expired %d stale pending generations', expired)
        except Exception:
            log.exception('expiring stale generations failed; will retry')


def create_app(engine: Engine | None = None, expire_every: float | None = None,
               pending_timeout: timedelta = timedelta(hours=1)) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active_engine = engine if engine is not None else make_engine()
        app.state.service = CreditsService(active_engine)
        expirer = asyncio.create_task(expire_loop(app.state.service, expire_every, pending_timeout)) if expire_every else None
        try:
            yield
        finally:
            if expirer is not None:
                expirer.cancel()
                with suppress(asyncio.CancelledError):
                    await expirer
            if engine is None:
                active_engine.dispose()

    app = FastAPI(title='Credits and generations', version='1.0.0', lifespan=lifespan)

    def service(request: Request) -> CreditsService:
        return request.app.state.service

    @app.exception_handler(DomainError)
    async def domain_error(request: Request, exc: DomainError):
        return JSONResponse(status_code=exc.status, content={'detail': exc.detail})

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request: Request, exc: RequestValidationError):
        # Do not echo raw input/body (may include secrets or non-JSON-safe values).
        errors = [{'loc': list(e['loc']), 'msg': e['msg'], 'type': e['type']} for e in exc.errors()]
        return JSONResponse(status_code=422, content={'detail': errors})

    @app.exception_handler(PoolTimeout)
    async def pool_timeout(request: Request, exc: PoolTimeout):
        log.warning('database pool exhausted')
        return JSONResponse(status_code=503, content={'detail': 'database temporarily unavailable'}, headers={'Retry-After': '1'})

    @app.exception_handler(DBAPIError)
    async def db_error(request: Request, exc: DBAPIError):
        code = getattr(exc.orig, 'sqlstate', None)
        log.error('database operation failed: sqlstate=%s', code)
        if exc.connection_invalidated or (isinstance(exc, OperationalError) and not code) or (code and (code.startswith('08') or code in {'40001', '40P01', '55P03', '57014', '57P01', '57P02', '57P03', '53300'})):
            return JSONResponse(status_code=503, content={'detail': 'database temporarily unavailable; outcome may be unknown'}, headers={'Retry-After': '1'})
        return JSONResponse(status_code=500, content={'detail': 'database operation failed'})

    @app.post('/topup', response_model=PaymentReceipt, responses={409: {'description': 'Conflicting payment'}, 503: {'description': 'Database unavailable'}})
    def topup(data: Topup, svc: Annotated[CreditsService, Depends(service)]):
        return svc.topup(data)

    @app.post('/generations', status_code=201, response_model=Generation, responses={402: {'description': 'Insufficient credits'}, 503: {'description': 'Database unavailable'}})
    def create_generation(data: CreateGeneration, svc: Annotated[CreditsService, Depends(service)],
                          idempotency_key: Annotated[Identifier | None, Header()] = None):
        return svc.create(data.user_id, idempotency_key)

    @app.post('/generations/{id}/complete', response_model=Generation, responses={404: {'description': 'Not found'}, 409: {'description': 'Conflicting completion'}, 503: {'description': 'Database unavailable'}})
    def complete(id: str, data: Complete, svc: Annotated[CreditsService, Depends(service)]):
        # Spec: a nonexistent generation is 404. An id that is not a UUID cannot exist either.
        try:
            generation_id = UUID(id)
        except ValueError:
            raise DomainError(404, 'generation not found')
        return svc.complete(generation_id, data.ok)

    @app.get('/balance', response_model=Balance, responses={503: {'description': 'Database unavailable'}})
    def balance(user_id: Identifier, svc: Annotated[CreditsService, Depends(service)]):
        return svc.balance(user_id)

    return app


app = create_app(
    expire_every=float(os.getenv('EXPIRE_EVERY_SECONDS', '60')),
    pending_timeout=timedelta(seconds=int(os.getenv('PENDING_TIMEOUT_SECONDS', '3600'))),
)
