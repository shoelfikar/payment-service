-- +goose Up
-- internal/payment is the only code that writes these tables.
CREATE TABLE payments (
    id uuid PRIMARY KEY,
    merchant_id text NOT NULL,
    order_reference text NOT NULL,
    amount_idr bigint NOT NULL CHECK (amount_idr > 0),
    status text NOT NULL CHECK (status IN ('OPEN', 'PAID', 'EXPIRED')),
    -- The random part of the payment page address.
    checkout_token text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    -- Set while an OVO attempt blocks new attempts.
    locked_until timestamptz,
    UNIQUE (merchant_id, order_reference)
);

CREATE TABLE attempts (
    id uuid PRIMARY KEY,
    payment_id uuid NOT NULL REFERENCES payments,
    -- 1 for the first attempt of a payment.
    number int NOT NULL,
    method text NOT NULL CHECK (method IN ('QRIS', 'VA', 'OVO', 'DANA', 'SHOPEEPAY')),
    provider text NOT NULL CHECK (provider IN ('XENDIT', 'MIDTRANS', 'DOKU')),
    reference_id text NOT NULL UNIQUE,
    -- X-EXTERNAL-ID for DOKU and Idempotency-Key for Midtrans.
    provider_key text NOT NULL UNIQUE,
    status text NOT NULL CHECK (status IN ('SENDING', 'UNKNOWN', 'PENDING', 'PAID', 'FAILED', 'EXPIRED', 'NOT_CREATED')),
    not_created_reason text NOT NULL CHECK (not_created_reason IN ('', 'NOT_SENT', 'REJECTED', 'NOT_FOUND')),
    -- Empty until a provider tells it.
    provider_transaction_id text NOT NULL,
    -- What the payment page shows, as common.v1.Instruction in JSON.
    instruction jsonb,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE (payment_id, number),
    CHECK ((status = 'NOT_CREATED') = (not_created_reason <> ''))
);

-- Money that did not settle a payment. An admin decides what to do with it.
CREATE TABLE review_items (
    id uuid PRIMARY KEY,
    attempt_id uuid NOT NULL REFERENCES attempts,
    provider text NOT NULL,
    provider_transaction_id text NOT NULL,
    amount_idr bigint NOT NULL,
    reason text NOT NULL CHECK (reason IN ('EXTRA_PAYMENT', 'WRONG_AMOUNT')),
    status text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'DONE')),
    created_at timestamptz NOT NULL,
    UNIQUE (provider, provider_transaction_id)
);
