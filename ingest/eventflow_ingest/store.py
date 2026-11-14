"""Store one validated batch in a single transaction. See docs/contracts.md §2-3.

Invariant: every event key lives in exactly one table, `events` (valid) or `rejected_events` (invalid).
Flow: lock the source -> look up which keys already exist -> classify each event -> insert -> commit.
The API returns 200 only after this function returns, so a 200 always means "committed".
"""

import hashlib
import json
import time
from typing import Any

import asyncpg

from .validation import Rejected, Valid

# Advisory locks use the two-int4 form (namespace, hash). PostgreSQL keeps that key space separate
# from the single-bigint form used by the migration lock, so the two can never collide.
SOURCE_LOCK_NAMESPACE = 1

EXISTING_SQL = """
WITH k AS (SELECT * FROM unnest($2::bigint[], $3::bigint[]) AS k(spool_epoch, seq))
SELECT 'events' AS tbl, spool_epoch, seq, payload_sha256 AS sha
  FROM events JOIN k USING (spool_epoch, seq) WHERE source_id = $1
UNION ALL
SELECT 'rejected_events', spool_epoch, seq, raw_sha256
  FROM rejected_events JOIN k USING (spool_epoch, seq) WHERE source_id = $1
"""

# unnest() turns parallel arrays into rows: one statement and one round trip for the whole batch.
INSERT_EVENTS_SQL = """
INSERT INTO events (source_id, spool_epoch, seq, event_type, schema_version, event_time_ns,
                    admitted_time_ns, stored_time_ns, payload, payload_sha256)
SELECT $1, spool_epoch, seq, event_type, schema_version, event_time_ns, admitted_time_ns, $2, payload, sha
  FROM unnest($3::bigint[], $4::bigint[], $5::text[], $6::int[], $7::bigint[], $8::bigint[],
              $9::jsonb[], $10::bytea[])
    AS t(spool_epoch, seq, event_type, schema_version, event_time_ns, admitted_time_ns, payload, sha)
"""

INSERT_REJECTED_SQL = """
INSERT INTO rejected_events (source_id, spool_epoch, seq, reason, raw, raw_sha256)
SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::text[], $5::jsonb[], $6::bytea[])
"""

INSERT_CONFLICTS_SQL = """
INSERT INTO event_conflicts (source_id, spool_epoch, seq, existing_sha256, incoming_sha256, incoming_payload)
SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::bytea[], $5::bytea[], $6::jsonb[])
"""


def canonical_json(value: Any) -> str:
    """Keys sorted, no whitespace, non-ASCII kept as UTF-8. Same content -> same string -> same hash."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def content_of(item: Valid | Rejected) -> Any:
    """What defines 'the same event': the payload if valid, the whole raw event if not."""
    return item.envelope.payload if isinstance(item, Valid) else item.raw


def fingerprint(item: Valid | Rejected) -> bytes:
    return hashlib.sha256(canonical_json(content_of(item)).encode()).digest()


async def store_batch(pool: asyncpg.Pool, items: list[Valid | Rejected]) -> list[dict[str, Any]]:
    """Classify and store a batch atomically. Returns one result per item, in input order.

    Raises on any database error. Nothing is committed in that case, and resending is safe.
    """
    source_id = items[0].key.source_id  # validation guarantees one source per batch
    hashes = [fingerprint(item) for item in items]

    async with pool.acquire() as conn, conn.transaction():
        # One writer per source at a time, so "check what exists, then insert" can't race with
        # another request for the same keys. Different sources still run in parallel. The lock is
        # released automatically at commit/rollback.
        await conn.execute("SELECT pg_advisory_xact_lock($1, hashtext($2))", SOURCE_LOCK_NAMESPACE, source_id)

        rows = await conn.fetch(
            EXISTING_SQL, source_id, [i.key.spool_epoch for i in items], [i.key.seq for i in items]
        )
        existing = {(r["spool_epoch"], r["seq"]): (r["tbl"], r["sha"]) for r in rows}

        results: list[dict[str, Any]] = []
        new_valid: list[tuple[Valid, bytes]] = []
        new_rejected: list[tuple[Rejected, bytes]] = []
        conflicts: list[tuple[Valid | Rejected, bytes, bytes]] = []
        for item, sha in zip(items, hashes, strict=True):
            is_valid = isinstance(item, Valid)
            table = "events" if is_valid else "rejected_events"
            found = existing.get((item.key.spool_epoch, item.key.seq))
            if found is None:
                status = "stored" if is_valid else "rejected"
                (new_valid if is_valid else new_rejected).append((item, sha))
            elif found == (table, sha):
                status = "duplicate" if is_valid else "rejected"  # a resend: nothing to write
            else:
                status = "conflict"  # same key, different content (or valid vs invalid): a producer bug
                conflicts.append((item, found[1], sha))

            result: dict[str, Any] = {"seq": item.key.seq, "status": status}
            if status == "rejected":
                result["reason"] = item.reason
            results.append(result)

        # Plain INSERTs, not ON CONFLICT DO NOTHING: under the lock a key collision "can't happen",
        # so if it ever does, we want a loud error and a rollback (-> 503 -> safe retry),
        # not a silent skip that would make us report "stored" for a row we didn't write.
        if new_valid:
            await conn.execute(
                INSERT_EVENTS_SQL,
                source_id,
                time.time_ns(),
                [v.key.spool_epoch for v, _ in new_valid],
                [v.key.seq for v, _ in new_valid],
                [v.envelope.event_type for v, _ in new_valid],
                [v.envelope.schema_version for v, _ in new_valid],
                [v.envelope.event_time_ns for v, _ in new_valid],
                [v.envelope.admitted_time_ns for v, _ in new_valid],
                [canonical_json(v.envelope.payload) for v, _ in new_valid],
                [sha for _, sha in new_valid],
            )
        if new_rejected:
            await conn.execute(
                INSERT_REJECTED_SQL,
                source_id,
                [r.key.spool_epoch for r, _ in new_rejected],
                [r.key.seq for r, _ in new_rejected],
                [r.reason for r, _ in new_rejected],
                [canonical_json(r.raw) for r, _ in new_rejected],
                [sha for _, sha in new_rejected],
            )
        if conflicts:
            await conn.execute(
                INSERT_CONFLICTS_SQL,
                source_id,
                [c.key.spool_epoch for c, _, _ in conflicts],
                [c.key.seq for c, _, _ in conflicts],
                [old for _, old, _ in conflicts],
                [new for _, _, new in conflicts],
                [canonical_json(content_of(c)) for c, _, _ in conflicts],
            )
    return results
