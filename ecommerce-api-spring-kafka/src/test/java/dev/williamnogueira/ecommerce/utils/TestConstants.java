package dev.williamnogueira.ecommerce.utils;

import lombok.experimental.UtilityClass;

import java.util.UUID;

@UtilityClass
public class TestConstants {
    public static final UUID ID = UUID.fromString("00000000-0000-0000-0000-000000000000");
    public static final String IDEMPOTENCY_KEY = "7f8c5a7d-1a2b-4b8f-9cc7-36c175bd90fa";
}
