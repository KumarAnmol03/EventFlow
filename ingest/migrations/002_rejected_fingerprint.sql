-- 002: fingerprint rejected events too, so a resent bad event can be told apart from a changed one.
-- 001 is never edited: a migration that may already have run anywhere is history, not a draft.

-- SHA-256 of the canonical JSON of the whole raw event (rejected events may not have a valid payload).
-- NOT NULL without a default only succeeds while the table is empty, which is true for every
-- database so far (pre-v0.1). It fails loudly otherwise, rather than inventing fingerprints.
ALTER TABLE rejected_events
    ADD COLUMN raw_sha256 BYTEA NOT NULL CHECK (length(raw_sha256) = 32);

COMMENT ON COLUMN event_conflicts.incoming_payload IS
    'The incoming payload, or the whole raw event if the incoming event failed validation';
