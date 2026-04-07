-- +goose Up
-- A webhook can get lost, so attempts that wait for money are looked up too.
UPDATE attempts SET next_lookup_at = now() WHERE status = 'PENDING';
ALTER TABLE attempts ADD CHECK ((status IN ('SENDING', 'UNKNOWN', 'PENDING')) = (next_lookup_at IS NOT NULL));

-- In the order of ClaimLookup.
DROP INDEX attempts_next_lookup;
CREATE INDEX attempts_next_lookup ON attempts ((status = 'PENDING'), next_lookup_at) WHERE next_lookup_at IS NOT NULL;

CREATE INDEX payments_open ON payments (expires_at) WHERE status = 'OPEN';
