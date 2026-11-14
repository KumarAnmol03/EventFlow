import copy
import os
from urllib.parse import urlparse

import pytest

from eventflow_ingest.db import apply_migrations, create_pool

# Database tests run against a real PostgreSQL. Locally they are skipped unless this is set;
# in CI a missing URL is an error, so they can never be skipped silently there.
TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
if os.environ.get("CI") and not TEST_DATABASE_URL:
    raise RuntimeError("CI must set TEST_DATABASE_URL so database tests run instead of being skipped")
requires_db = pytest.mark.skipif(not TEST_DATABASE_URL, reason="set TEST_DATABASE_URL to run database tests")

SOURCE = "edge-01"
TOKEN = "test-token-edge-01"
EPOCH = "7212650312774612501"

_VALID_EVENT = {
    "source_id": SOURCE,
    "spool_epoch": EPOCH,
    "seq": 1,
    "event_type": "detection",
    "schema_version": 1,
    "event_time_ns": 1_793_520_000_123_456_789,
    "admitted_time_ns": 1_793_520_000_130_000_000,
    "payload": {
        "tracker_run_id": "r3",
        "track_id": 42,
        "class": "person",
        "confidence": 0.91,
        "bbox": [0.12, 0.40, 0.08, 0.22],
    },
}


def make_event(**overrides):
    """A valid detection event; pass field=value to change fields, or field=DELETE to drop one."""
    event = copy.deepcopy(_VALID_EVENT)
    for name, value in overrides.items():
        if value is DELETE:
            event.pop(name, None)
        else:
            event[name] = value
    return event


DELETE = object()


@pytest.fixture
def event():
    return make_event()


@pytest.fixture
def anyio_backend():
    """Run `@pytest.mark.anyio` tests on asyncio (asyncpg is asyncio-only)."""
    return "asyncio"


@pytest.fixture
async def pool():
    """A pool on a freshly emptied test database. Refuses any database not named *_test."""
    if not urlparse(TEST_DATABASE_URL).path.endswith("_test"):
        raise RuntimeError("TEST_DATABASE_URL must point at a database whose name ends in _test")
    pool = await create_pool(TEST_DATABASE_URL)
    await apply_migrations(pool)
    await pool.execute("TRUNCATE events, event_conflicts, rejected_events")
    yield pool
    await pool.close()
