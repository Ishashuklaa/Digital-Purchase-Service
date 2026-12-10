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

    public List<PaymentOutboxEvent> findUnpublished(int limit) {
        return jdbcTemplate.query("""
                SELECT id, order_id
                FROM payment_outbox
                WHERE published_at IS NULL
                ORDER BY created_at
                LIMIT ?
                """, (resultSet, rowNum) -> new PaymentOutboxEvent(
                resultSet.getObject("id", UUID.class),
                resultSet.getObject("order_id", UUID.class).toString()
        ), limit);
    }

    public void markPublished(UUID eventId) {
        jdbcTemplate.update("""
                UPDATE payment_outbox
                SET published_at = NOW()
                WHERE id = ? AND published_at IS NULL
                """, eventId);
    }
}
