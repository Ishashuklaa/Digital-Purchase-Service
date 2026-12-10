package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
@RequiredArgsConstructor
public class PaymentAttemptRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Claims an order once. The database primary key makes the claim atomic
     * across concurrent Kafka deliveries and application instances.
     */
    public PaymentAttemptStatus claim(String orderId) {
        int inserted = jdbcTemplate.update("""
                INSERT INTO payment_attempts (order_id, status, updated_at)
                VALUES (CAST(? AS UUID), 'PROCESSING', NOW())
                ON CONFLICT (order_id) DO NOTHING
                """, orderId);

        if (inserted == 1) {
            return PaymentAttemptStatus.CLAIMED;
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

    /**
     * The authorization state and its confirmation event are committed together.
     * The unique outbox key prevents duplicate confirmation records.
     */
    @Transactional
    public void markAuthorizedAndEnqueueConfirmation(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.AUTHORIZED);
        jdbcTemplate.update("""
                INSERT INTO payment_outbox (order_id, event_type, created_at)
                VALUES (CAST(? AS UUID), 'PAYMENT_AUTHORIZED', NOW())
                ON CONFLICT (order_id, event_type) DO NOTHING
                """, orderId);
    }

    /**
     * A decline is definitive only after the provider has returned a client error.
     * Keep the attempt and order state in one transaction so redelivery cannot
     * observe a declined attempt while the order remains pending.
     */
    @Transactional
    public void markDeclinedAndFailOrder(String orderId) {
        updateStatus(orderId, PaymentAttemptStatus.DECLINED);

        int updatedOrders = jdbcTemplate.update("""
                UPDATE order_table
                SET status = 'FAILED'
                WHERE id = CAST(? AS UUID) AND status = 'PENDING'
                """, orderId);
        if (updatedOrders != 1) {
            throw new IllegalStateException(
                    "Expected a pending order when declining payment for order " + orderId);
        }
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
