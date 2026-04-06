-- +goose Up
-- The trace of the request that made the payment. Lookups and webhooks come
-- later and continue it. Empty for payments that are older than this column.
ALTER TABLE payments ADD COLUMN traceparent text NOT NULL DEFAULT '';
