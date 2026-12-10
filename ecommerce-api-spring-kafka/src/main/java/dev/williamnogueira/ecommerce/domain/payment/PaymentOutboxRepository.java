package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class PaymentOutboxRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Atomically leases a batch of pending rows. SKIP LOCKED lets concurrent
     * publishers claim different rows without waiting on one another.
     * Expired leases are eligible again after a crashed publisher.
     */
    public List<PaymentOutboxEvent> claimPending(int limit, UUID claimToken, int leaseSeconds) {
        return jdbcTemplate.query("""
                WITH candidates AS (
                    SELECT id
                    FROM payment_outbox
                    WHERE published_at IS NULL
                      AND (claimed_until IS NULL OR claimed_until < NOW())
                    ORDER BY created_at
                    FOR UPDATE SKIP LOCKED
                    LIMIT ?
                )
                UPDATE payment_outbox AS outbox
                SET claimed_by = CAST(? AS UUID),
                    claimed_until = NOW() + (? * INTERVAL '1 second')
                FROM candidates
                WHERE outbox.id = candidates.id
                RETURNING outbox.id, outbox.order_id
                """, (resultSet, rowNum) -> new PaymentOutboxEvent(
                resultSet.getObject("id", UUID.class),
                resultSet.getObject("order_id", UUID.class).toString(),
                claimToken
        ), limit, claimToken.toString(), leaseSeconds);
    }

    public boolean markPublished(UUID eventId, UUID claimToken) {
        return jdbcTemplate.update("""
                UPDATE payment_outbox
                SET published_at = NOW(), claimed_by = NULL, claimed_until = NULL
                WHERE id = ? AND claimed_by = ? AND published_at IS NULL
                """, eventId, claimToken) == 1;
    }

    public void releaseClaim(UUID eventId, UUID claimToken) {
        jdbcTemplate.update("""
                UPDATE payment_outbox
                SET claimed_by = NULL, claimed_until = NULL
                WHERE id = ? AND claimed_by = ? AND published_at IS NULL
                """, eventId, claimToken);
    }
}
