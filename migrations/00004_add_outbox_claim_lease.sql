-- +goose Up
ALTER TABLE outbox
    ADD COLUMN claim_token TEXT,
    ADD COLUMN lease_until TIMESTAMPTZ;

CREATE INDEX idx_outbox_processing_lease
    ON outbox(lease_until)
    WHERE status = 'PROCESSING';

-- +goose Down
DROP INDEX IF EXISTS idx_outbox_processing_lease;

ALTER TABLE outbox
    DROP COLUMN IF EXISTS claim_token,
    DROP COLUMN IF EXISTS lease_until;
