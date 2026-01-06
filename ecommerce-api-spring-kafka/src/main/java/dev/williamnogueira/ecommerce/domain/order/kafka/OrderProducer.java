package dev.williamnogueira.ecommerce.domain.order.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.CLEAR_CART_TOPIC;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void clearShoppingCart(String customerId) {
        log.info("Publishing clear cart event to Kafka for Customer ID: [{}]", customerId);
        kafkaTemplate.send(CLEAR_CART_TOPIC, customerId);
    }
}
