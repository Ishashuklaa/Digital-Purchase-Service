package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.UUID;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_RESPONSE_TOPIC;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentOutboxPublisher {

    private final PaymentOutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${payment.outbox.batch-size:50}")
    private int batchSize;

    @Value("${payment.outbox.lease-seconds:120}")
    private int leaseSeconds;

    @Scheduled(fixedDelayString = "${payment.outbox.poll-interval-ms:1000}")
    public void publishPendingEvents() {
        UUID claimToken = UUID.randomUUID();
        for (var event : outboxRepository.claimPending(batchSize, claimToken, leaseSeconds)) {
            try {
                // Order ID as key preserves per-order partition ordering.
                // Wait for broker acknowledgement before marking the event published.
                kafkaTemplate.send(PAYMENT_RESPONSE_TOPIC, event.orderId(), event.orderId()).get();
                if (!outboxRepository.markPublished(event.id(), event.claimToken())) {
                    log.warn("Outbox event [{}] was published but its lease was no longer owned by this worker.",
                            event.id());
                } else {
                    log.info("Published payment confirmation outbox event [{}] for order [{}].",
                            event.id(), event.orderId());
                }
            } catch (Exception e) {
                // Release promptly; the lease also expires if this process crashes.
                outboxRepository.releaseClaim(event.id(), event.claimToken());
                log.error("Could not publish payment confirmation for order [{}]. It will be retried.",
                        event.orderId(), e);
            }
        }
    }
}
