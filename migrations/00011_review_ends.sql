-- +goose Up
-- When the customer paid, and how the review ended. An admin and a note are only
-- there if no refund ended it. The admins are in the database of gateway-service.
ALTER TABLE review_items
    ADD COLUMN paid_at timestamptz,
    ADD COLUMN done_at timestamptz,
    ADD COLUMN admin_id text NOT NULL DEFAULT '',
    ADD COLUMN note text NOT NULL DEFAULT '';
-- Nobody stored it before this column, so the time when we learned of it must do.
UPDATE review_items SET paid_at = created_at;
UPDATE review_items r SET status = 'DONE', done_at = now() FROM attempts a
    WHERE a.id = r.attempt_id AND r.provider_transaction_id IN (a.provider_transaction_id, a.reference_id)
        AND (SELECT sum(amount_idr) FROM refunds WHERE attempt_id = a.id AND status = 'SUCCEEDED') >= r.amount_idr;
ALTER TABLE review_items
    ALTER COLUMN paid_at SET NOT NULL,
    ADD CHECK ((status = 'DONE') = (done_at IS NOT NULL)),
    ADD CHECK ((admin_id = '') = (note = '')),
    ADD CHECK (status = 'DONE' OR note = '');
CREATE INDEX review_items_attempt ON review_items (attempt_id);
