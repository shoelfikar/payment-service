-- +goose Up
ALTER TABLE attempts
    -- When the result became unknown. A replacement follows some time later.
    ADD COLUMN unknown_at timestamptz,
    -- When to ask the provider again. NULL means never.
    ADD COLUMN next_lookup_at timestamptz;

UPDATE attempts SET unknown_at = now(), next_lookup_at = now() WHERE status = 'UNKNOWN';
UPDATE attempts SET next_lookup_at = now() WHERE status = 'SENDING';

ALTER TABLE attempts ADD CHECK (status <> 'UNKNOWN' OR (unknown_at IS NOT NULL AND next_lookup_at IS NOT NULL));
CREATE INDEX attempts_next_lookup ON attempts (next_lookup_at) WHERE next_lookup_at IS NOT NULL;
