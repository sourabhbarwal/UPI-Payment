-- +goose Up
CREATE TABLE bank_response_inbox (
    transaction_id VARCHAR(100) NOT NULL,
    response_type VARCHAR(10) NOT NULL,
    bank_reference_id VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (transaction_id, response_type, bank_reference_id)
);

-- +goose Down
DROP TABLE IF EXISTS bank_response_inbox;
