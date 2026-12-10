CREATE TABLE payment_attempts (
    order_id UUID PRIMARY KEY,
    status VARCHAR(20) NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_payment_attempt_status
        CHECK (status IN ('PROCESSING', 'AUTHORIZED', 'DECLINED', 'UNKNOWN'))
);

CREATE INDEX idx_payment_attempts_status_updated_at
    ON payment_attempts (status, updated_at);
