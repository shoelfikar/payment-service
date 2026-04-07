-- +goose Up
CREATE TABLE idempotency_keys (
    merchant_id text NOT NULL,
    key text NOT NULL,
    request_hash bytea NOT NULL,
    -- Checked at commit, because the key is stored before its payment. That
    -- way the primary key decides which of two equal requests is the first.
    payment_id uuid NOT NULL REFERENCES payments DEFERRABLE INITIALLY DEFERRED,
    -- The first answer, as payment.v1.Payment. Empty until there is one.
    answer bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, key)
);
CREATE INDEX ON idempotency_keys (created_at);
