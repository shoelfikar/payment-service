-- +goose Up
-- What the customer paid, and so the limit of the refunds. 0 until then. An old
-- attempt whose money needs a review has the amount there.
ALTER TABLE attempts ADD COLUMN paid_idr bigint NOT NULL DEFAULT 0;
UPDATE attempts SET paid_idr = coalesce(
    (SELECT amount_idr FROM review_items r WHERE r.attempt_id = attempts.id AND r.provider_transaction_id IN (attempts.provider_transaction_id, attempts.reference_id) LIMIT 1),
    (SELECT amount_idr FROM payments WHERE id = payment_id))
WHERE status = 'PAID';

CREATE TABLE refunds (
    id uuid PRIMARY KEY,
    attempt_id uuid NOT NULL REFERENCES attempts,
    amount_idr bigint NOT NULL CHECK (amount_idr > 0),
    status text NOT NULL CHECK (status IN ('SENDING', 'UNKNOWN', 'PENDING', 'NEEDS_REVIEW', 'SUCCEEDED', 'FAILED')),
    reference_id text NOT NULL UNIQUE,
    -- X-EXTERNAL-ID for DOKU.
    provider_key text NOT NULL UNIQUE,
    -- Both are empty until a provider tells them. The code is that of a refusal.
    provider_refund_id text NOT NULL,
    provider_code text NOT NULL,
    created_at timestamptz NOT NULL
);
CREATE INDEX ON refunds (attempt_id);
-- internal/payment allows one refund at a time that is not done. This index
-- covers only new ones, because a refund that we took for failed can turn up at
-- the provider while another one runs.
CREATE UNIQUE INDEX refunds_one_sending ON refunds (attempt_id) WHERE status = 'SENDING';

-- Set for the key of a refund. Its answer is a payment.v1.Refund. Checked at
-- commit for the same reason as payment_id.
ALTER TABLE idempotency_keys ADD COLUMN refund_id uuid REFERENCES refunds DEFERRABLE INITIALLY DEFERRED;
