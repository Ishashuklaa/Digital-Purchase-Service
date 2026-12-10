package dev.williamnogueira.ecommerce.domain.payment;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_RESPONSE_TOPIC;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentOutboxPublisher {

    private final PaymentOutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${payment.outbox.batch-size:50}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${payment.outbox.poll-interval-ms:1000}")
    public void publishPendingEvents() {
        for (var event : outboxRepository.findUnpublished(batchSize)) {
            try {
                // Wait for broker acknowledgement before marking the event published.
                kafkaTemplate.send(PAYMENT_RESPONSE_TOPIC, event.orderId()).get();
                outboxRepository.markPublished(event.id());
                log.info("Published payment confirmation outbox event [{}] for order [{}].",
                        event.id(), event.orderId());
            } catch (Exception e) {
                // Leave the row pending. A later poll retries; consumers must be idempotent.
                log.error("Could not publish payment confirmation for order [{}]. It will be retried.",
                        event.orderId(), e);
            }
        }
    }
}
