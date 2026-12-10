package dev.williamnogueira.ecommerce.domain.payment;

public enum PaymentAttemptStatus {
    PROCESSING,
    AUTHORIZED,
    DECLINED,
    RETRYABLE
}
