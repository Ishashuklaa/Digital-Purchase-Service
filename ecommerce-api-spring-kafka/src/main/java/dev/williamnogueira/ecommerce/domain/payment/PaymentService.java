package dev.williamnogueira.ecommerce.domain.payment;

import dev.williamnogueira.ecommerce.domain.order.OrderService;
import dev.williamnogueira.ecommerce.domain.order.OrderStatusEnum;
import dev.williamnogueira.ecommerce.domain.payment.dto.PaymentRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.GROUP_ID;
import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_RESPONSE_TOPIC;
import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_TOPIC;

@Service
@Slf4j
public class PaymentService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WebClient webClient;
    private final OrderService orderService;
    private final PaymentAttemptRepository paymentAttemptRepository;

    public PaymentService(
            @Value("${payment.api.url}") String paymentApiUrl,
            WebClient.Builder webClientBuilder,
            KafkaTemplate<String, String> kafkaTemplate,
            OrderService orderService,
            PaymentAttemptRepository paymentAttemptRepository
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.webClient = webClientBuilder.baseUrl(paymentApiUrl).build();
        this.orderService = orderService;
        this.paymentAttemptRepository = paymentAttemptRepository;
    }

    @KafkaListener(topics = PAYMENT_TOPIC, groupId = GROUP_ID)
    public void processPayment(String orderId) {
        log.info("Received payment processing event for Order ID: [{}]", orderId);

        var attemptStatus = paymentAttemptRepository.claim(orderId);
        if (attemptStatus == PaymentAttemptStatus.AUTHORIZED) {
            // The provider call already succeeded; retry only the internal confirmation.
            kafkaTemplate.send(PAYMENT_RESPONSE_TOPIC, orderId);
            return;
        }
        if (attemptStatus != PaymentAttemptStatus.PROCESSING) {
            log.warn("Skipping payment event for Order ID: [{}] with existing attempt status [{}].",
                    orderId, attemptStatus);
            return;
        }

        var body = new PaymentRequest(orderId);
        try {
            webClient.post()
                    .uri("/")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();
        } catch (WebClientResponseException e) {
            if (e.getStatusCode().is4xxClientError()) {
                log.warn("Payment declined for Order ID: [{}]. Reason: {}", orderId, e.getMessage());
                paymentAttemptRepository.markDeclined(orderId);
                orderService.updateStatus(orderId, OrderStatusEnum.FAILED);
                return;
            }

            // A server error may be returned after the remote system has performed the operation.
            paymentAttemptRepository.markUnknown(orderId);
            log.error("Payment outcome is unknown after server error for Order ID: [{}]", orderId, e);
            throw e;
        } catch (RuntimeException e) {
            // A timeout or connection reset does not prove the remote operation was not performed.
            paymentAttemptRepository.markUnknown(orderId);
            log.error("Payment outcome is unknown after transport failure for Order ID: [{}]", orderId, e);
            throw e;
        }

        paymentAttemptRepository.markAuthorized(orderId);
        log.info("Payment authorized for Order ID: [{}]. Publishing confirmation.", orderId);
        kafkaTemplate.send(PAYMENT_RESPONSE_TOPIC, orderId);
    }
}
