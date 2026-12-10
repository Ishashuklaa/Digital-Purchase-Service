CREATE TABLE payment_outbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    published_at TIMESTAMP NULL,
    CONSTRAINT uq_payment_outbox_order_event UNIQUE (order_id, event_type)
);

CREATE INDEX idx_payment_outbox_pending
    ON payment_outbox (created_at)
    WHERE published_at IS NULL;
