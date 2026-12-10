package dev.williamnogueira.ecommerce.domain.payment;

import dev.williamnogueira.ecommerce.EcommerceApplication;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_RESPONSE_TOPIC;
import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest(
        classes = EcommerceApplication.class,
        properties = {
                "spring.kafka.listener.auto-startup=false",
                "spring.cache.type=none",
                "spring.data.redis.repositories.enabled=false",
                "redis.host=localhost",
                "redis.port=6379",
                "payment.outbox.poll-interval-ms=3600000"
        }
)
class PaymentOutboxIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:14-alpine");

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @DynamicPropertySource
    static void registerInfrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("payment.api.url", () -> "http://localhost:9999");
    }

    @Autowired
    private PaymentAttemptRepository paymentAttemptRepository;

    @Autowired
    private PaymentOutboxRepository paymentOutboxRepository;

    @Autowired
    private PaymentOutboxPublisher paymentOutboxPublisher;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void claimsPaymentOnceAndPublishesItsConfirmationThroughKafka() {
        String orderId = UUID.randomUUID().toString();

        assertThat(paymentAttemptRepository.claim(orderId))
                .isEqualTo(PaymentAttemptStatus.CLAIMED);
        assertThat(paymentAttemptRepository.claim(orderId))
                .isEqualTo(PaymentAttemptStatus.PROCESSING);

        paymentAttemptRepository.markAuthorizedAndEnqueueConfirmation(orderId);
        paymentAttemptRepository.markAuthorizedAndEnqueueConfirmation(orderId);

        assertThat(paymentAttemptRepository.findStatus(orderId))
                .isEqualTo(PaymentAttemptStatus.AUTHORIZED);
        assertThat(countOutboxEvents(orderId)).isEqualTo(1);

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-integration-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            consumer.subscribe(List.of(PAYMENT_RESPONSE_TOPIC));
            consumer.poll(Duration.ofSeconds(1));

            paymentOutboxPublisher.publishPendingEvents();

            var records = consumer.poll(Duration.ofSeconds(10));
            assertThat(records.records(PAYMENT_RESPONSE_TOPIC))
                    .extracting(record -> record.value())
                    .contains(orderId);
            assertThat(records.records(PAYMENT_RESPONSE_TOPIC))
                    .extracting(record -> record.key())
                    .contains(orderId);
        }

        Integer publishedCount = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM payment_outbox
                WHERE order_id = CAST(? AS UUID) AND published_at IS NOT NULL
                """, Integer.class, orderId);
        assertThat(publishedCount).isEqualTo(1);
    }

    @Test
    void leasesPendingEventsSoConcurrentPublishersCannotClaimTheSameRow() {
        String orderId = UUID.randomUUID().toString();
        paymentAttemptRepository.claim(orderId);
        paymentAttemptRepository.markAuthorizedAndEnqueueConfirmation(orderId);

        UUID firstWorker = UUID.randomUUID();
        UUID secondWorker = UUID.randomUUID();

        var firstClaim = paymentOutboxRepository.claimPending(10, firstWorker, 120);
        var secondClaim = paymentOutboxRepository.claimPending(10, secondWorker, 120);

        assertThat(firstClaim).hasSize(1);
        assertThat(secondClaim).isEmpty();
        assertThat(firstClaim.get(0).claimToken()).isEqualTo(firstWorker);

        paymentOutboxRepository.releaseClaim(firstClaim.get(0).id(), firstWorker);
        var retryClaim = paymentOutboxRepository.claimPending(10, secondWorker, 120);

        assertThat(retryClaim).hasSize(1);
        assertThat(retryClaim.get(0).claimToken()).isEqualTo(secondWorker);
    }

    private int countOutboxEvents(String orderId) {
        return jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM payment_outbox WHERE order_id = CAST(? AS UUID)
                """, Integer.class, orderId);
    }
}
