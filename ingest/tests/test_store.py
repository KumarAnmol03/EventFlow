"""store_batch against a real PostgreSQL: classification, idempotency, atomicity, concurrency."""

import asyncio

import asyncpg
import pytest
from conftest import SOURCE, make_event, requires_db

from eventflow_ingest import store
from eventflow_ingest.store import fingerprint, store_batch
from eventflow_ingest.validation import validate_batch

pytestmark = [pytest.mark.anyio, requires_db]


def batch(*events):
    return validate_batch({"events": list(events)}, SOURCE, 500)


def invalid(seq):
    event = make_event(seq=seq)
    event["payload"]["confidence"] = 9
    return event


def statuses(results):
    return [r["status"] for r in results]


async def count(pool, table):
    return await pool.fetchval(f"SELECT count(*) FROM {table}")


async def test_new_events_are_stored_with_hash_and_times(pool):
    results = await store_batch(pool, batch(make_event(seq=1), make_event(seq=2)))
    assert results == [{"seq": 1, "status": "stored"}, {"seq": 2, "status": "stored"}]

    row = await pool.fetchrow("SELECT * FROM events WHERE seq = 1")
    items = batch(make_event(seq=1))
    assert row["payload_sha256"] == fingerprint(items[0])
    assert row["stored_time_ns"] > 0
    assert row["event_time"] is not None  # generated column filled in by PostgreSQL


async def test_resending_a_batch_reports_duplicates_and_writes_nothing(pool):
    events = [make_event(seq=1), make_event(seq=2)]
    await store_batch(pool, batch(*events))
    results = await store_batch(pool, batch(*events))
    assert statuses(results) == ["duplicate", "duplicate"]
    assert await count(pool, "events") == 2


async def test_same_key_different_payload_is_a_recorded_conflict(pool):
    await store_batch(pool, batch(make_event(seq=1)))
    changed = make_event(seq=1)
    changed["payload"]["track_id"] = 99
    results = await store_batch(pool, batch(changed))

    assert statuses(results) == ["conflict"]
    conflict = await pool.fetchrow("SELECT * FROM event_conflicts")
    assert conflict["seq"] == 1 and conflict["existing_sha256"] != conflict["incoming_sha256"]
    # The stored row is never overwritten.
    assert await pool.fetchval("SELECT payload->>'track_id' FROM events WHERE seq = 1") == "42"


async def test_rejected_events_are_stored_once_and_stay_rejected(pool):
    first = await store_batch(pool, batch(invalid(1)))
    again = await store_batch(pool, batch(invalid(1)))

    assert first == again
    assert first[0]["status"] == "rejected" and "confidence" in first[0]["reason"]
    assert await count(pool, "rejected_events") == 1
    assert await count(pool, "events") == 0


async def test_a_key_lives_in_one_table_only(pool):
    # Stored as valid, later resent as invalid: a conflict, not a second row in rejected_events.
    await store_batch(pool, batch(make_event(seq=1)))
    results = await store_batch(pool, batch(invalid(1)))
    assert statuses(results) == ["conflict"]
    assert await count(pool, "rejected_events") == 0


async def test_mixed_batch_keeps_input_order(pool):
    await store_batch(pool, batch(make_event(seq=2)))
    results = await store_batch(pool, batch(make_event(seq=3), make_event(seq=2), invalid(1)))
    assert statuses(results) == ["stored", "duplicate", "rejected"]
    assert [r["seq"] for r in results] == [3, 2, 1]


async def test_failed_batch_commits_nothing(pool, monkeypatch):
    # Simulate a broken existence check, so the insert hits the primary key mid-batch.
    await store_batch(pool, batch(make_event(seq=1)))
    monkeypatch.setattr(
        store,
        "EXISTING_SQL",
        "SELECT NULL::text AS tbl, s AS spool_epoch, q AS seq, NULL::bytea AS sha"
        " FROM unnest($2::bigint[], $3::bigint[]) AS t(s, q) WHERE $1::text IS NULL",
    )
    with pytest.raises(asyncpg.UniqueViolationError):
        await store_batch(pool, batch(make_event(seq=2), make_event(seq=1)))
    # seq 2 was inserted in the same statement, then rolled back: all or nothing.
    assert await count(pool, "events") == 1


async def test_concurrent_identical_batches_store_each_event_once(pool):
    # The ambiguous-timeout case: the agent resends while the first attempt is still running.
    events = [make_event(seq=s) for s in range(1, 51)]
    a, b = await asyncio.gather(store_batch(pool, batch(*events)), store_batch(pool, batch(*events)))
    assert sorted([statuses(a)[0], statuses(b)[0]]) == ["duplicate", "stored"]
    assert await count(pool, "events") == 50
    assert await count(pool, "event_conflicts") == 0
