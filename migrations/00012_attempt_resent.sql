-- +goose Up
-- When the create was sent again to get a code that no search returns. It is
-- stored before that request, so a process that dies never sends a third one.
ALTER TABLE attempts ADD COLUMN resent_at timestamptz;
