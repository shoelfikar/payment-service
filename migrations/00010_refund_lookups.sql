-- +goose Up
-- When to read the list of the provider again. NULL means never. A refund that
-- is not done always has a time, or nobody would ever look at it again.
ALTER TABLE refunds ADD COLUMN next_lookup_at timestamptz;
UPDATE refunds SET next_lookup_at = now() WHERE status NOT IN ('SUCCEEDED', 'FAILED');
ALTER TABLE refunds ADD CHECK ((status IN ('SUCCEEDED', 'FAILED')) = (next_lookup_at IS NULL));
CREATE INDEX refunds_next_lookup ON refunds (next_lookup_at) WHERE next_lookup_at IS NOT NULL;

-- What an admin decided about a refund that the provider does not know, and why.
-- Rows are only added. The admins are in the database of gateway-service.
CREATE TABLE refund_decisions (
    refund_id uuid PRIMARY KEY REFERENCES refunds,
    admin_id text NOT NULL CHECK (admin_id <> ''),
    status text NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    note text NOT NULL CHECK (note <> ''),
    created_at timestamptz NOT NULL
);
