package dev.williamnogueira.ecommerce.domain.payment;

import java.util.UUID;

public record PaymentOutboxEvent(UUID id, String orderId, UUID claimToken) {
}
