package dev.williamnogueira.ecommerce.domain.payment;

public enum PaymentAttemptStatus {
    CLAIMED,
    PROCESSING,
    AUTHORIZED,
    DECLINED,
    UNKNOWN
}
