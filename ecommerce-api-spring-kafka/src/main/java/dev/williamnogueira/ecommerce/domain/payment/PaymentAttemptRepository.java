package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class PaymentAttemptRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Atomically claims a new or retryable payment attempt.
     * A unique order_id prevents concurrent Kafka deliveries from both claiming it.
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

        int reclaimed = jdbcTemplate.update("""
                UPDATE payment_attempts
                SET status = 'PROCESSING', updated_at = NOW()
                WHERE order_id = CAST(? AS UUID) AND status = 'RETRYABLE'
                """, orderId);

        if (reclaimed == 1) {
            return PaymentAttemptStatus.PROCESSING;
        }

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

    public void markRetryable(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.RETRYABLE);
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
