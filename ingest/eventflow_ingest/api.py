"""HTTP API. Run with: uvicorn eventflow_ingest.api:app"""

import json
import logging
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import cache
from typing import Annotated

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse

from .auth import AuthError, authenticate
from .config import Settings, load_settings
from .db import apply_migrations, create_pool
from .store import store_batch
from .validation import RequestError, validate_batch

MAX_BODY_BYTES = 5 * 1024 * 1024  # ~10 KB per event x 500 events
log = logging.getLogger("eventflow.ingest")


def _reject_constant(name: str):
    raise ValueError(f"{name} is not valid JSON")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):  # e.g. 1e400 overflows to inf, which PostgreSQL JSONB can't store
        raise ValueError(f"number out of range: {text[:20]}")
    return value


def parse_json(body: bytes):
    """Strict RFC 8259 JSON. Python's json module accepts NaN/Infinity by default; we don't."""
    return json.loads(body, parse_constant=_reject_constant, parse_float=_finite_float)


@cache
def get_settings() -> Settings:
    return load_settings()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Startup: open the DB pool and apply migrations. Shutdown: close the pool."""
    settings = get_settings()
    app.state.pool = await create_pool(settings.database_url)
    await apply_migrations(app.state.pool)
    yield
    await app.state.pool.close()


app = FastAPI(title="EventFlow ingest", version="0.1.0", lifespan=lifespan)


def error(status: int, code: str, message: str, **extra) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}, **extra})


@app.get("/healthz")
async def healthz() -> dict:
    """Liveness: the process is up. Says nothing about the database."""
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: Request):
    """Readiness: the database answers. Load balancers route traffic only to ready instances."""
    try:
        await request.app.state.pool.fetchval("SELECT 1")
    except Exception:
        return error(503, "not_ready", "database unavailable")
    return {"status": "ready"}


@app.post("/v1/events:batch")
async def ingest_batch(
    request: Request,
    settings: Annotated[Settings, Depends(get_settings)],
    authorization: Annotated[str | None, Header()] = None,
):
    # 1. Who is calling? Each token may write as exactly one source_id.
    try:
        source_id = authenticate(authorization, settings.agent_tokens)
    except AuthError as exc:
        return error(401, "unauthorized", str(exc))

    # 2. Is the body a reasonable size and valid JSON?
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        return error(413, "too_large", f"body exceeds {MAX_BODY_BYTES} bytes")
    try:
        decoded = parse_json(body)
    except RecursionError:
        return error(400, "bad_request", "JSON nested too deeply")
    except ValueError as exc:  # bad JSON, bad UTF-8, NaN/Infinity, overflowing numbers, huge integers
        return error(400, "bad_request", f"body is not valid JSON: {str(exc)[:200]}")

    # 3. Validate: identity problems fail the request; content problems reject single events.
    try:
        items = validate_batch(decoded, source_id, settings.max_batch_events)
    except RequestError as exc:
        code = "unauthorized" if exc.status == 401 else "bad_request"
        return error(exc.status, code, exc.message)
    except RecursionError:
        return error(400, "bad_request", "JSON nested too deeply")

    # 4. Store in one transaction. Any failure -> 503: nothing was committed, and resending is
    #    always safe because the key makes the write idempotent.
    try:
        results = await store_batch(request.app.state.pool, items)
    except Exception:
        log.exception("storing batch failed (source_id=%s); returning 503", source_id)
        return error(503, "unavailable", "storage failed; retry with backoff")
    return {"results": results}
