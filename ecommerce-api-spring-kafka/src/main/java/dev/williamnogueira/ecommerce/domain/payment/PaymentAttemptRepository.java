package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class PaymentAttemptRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Claims an order once. The database primary key makes the claim atomic
     * across concurrent Kafka deliveries and application instances.
     * Existing states are returned so an authorized payment can re-publish
     * its confirmation if the previous Kafka send failed.
     */
    public PaymentAttemptStatus claim(String orderId) {
        int inserted = jdbcTemplate.update("""
                INSERT INTO payment_attempts (order_id, status, updated_at)
                VALUES (CAST(? AS UUID), 'PROCESSING', NOW())
                ON CONFLICT (order_id) DO NOTHING
                """, orderId);

        if (inserted == 1) {
            return PaymentAttemptStatus.PROCESSING;
        }

        return jdbcTemplate.queryForObject("""
                SELECT status FROM payment_attempts WHERE order_id = CAST(? AS UUID)
                """, (resultSet, rowNum) ->
                PaymentAttemptStatus.valueOf(resultSet.getString("status")), orderId);
    }

    public PaymentAttemptStatus findStatus(String orderId) {
        return jdbcTemplate.queryForObject("""
                SELECT status FROM payment_attempts WHERE order_id = CAST(? AS UUID)
                """, (resultSet, rowNum) ->
                PaymentAttemptStatus.valueOf(resultSet.getString("status")), orderId);
    }

    public void markAuthorized(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.AUTHORIZED);
    }

    public void markDeclined(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.DECLINED);
    }

    public void markUnknown(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.UNKNOWN);
    }

    private void updateStatus(String orderId, PaymentAttemptStatus status) {
        int updated = jdbcTemplate.update("""
                UPDATE payment_attempts
                SET status = ?, updated_at = NOW()
                WHERE order_id = CAST(? AS UUID)
                """, status.name(), orderId);
        if (updated != 1) {
            throw new IllegalStateException("Payment attempt not found for order " + orderId);
        }
    }
}
