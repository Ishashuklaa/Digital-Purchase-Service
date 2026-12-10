package dev.williamnogueira.ecommerce.domain.payment;

import dev.williamnogueira.ecommerce.domain.order.OrderService;
import dev.williamnogueira.ecommerce.domain.order.OrderStatusEnum;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import static dev.williamnogueira.ecommerce.infrastructure.constants.KafkaConstants.PAYMENT_RESPONSE_TOPIC;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class PaymentServiceTest {

    private KafkaTemplate<String, String> kafkaTemplate;
    private OrderService orderService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        orderService = mock(OrderService.class);
    }

    @Test
    void processPaymentPublishesResponseWhenPaymentIsAuthorized() {
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(kafkaTemplate).send(PAYMENT_RESPONSE_TOPIC, "order-123");
        verifyNoInteractions(orderService);
    }

    @Test
    void processPaymentMarksOrderFailedWhenPaymentIsDeclined() {
        var service = paymentServiceReturning(HttpStatus.BAD_REQUEST);

        service.processPayment("order-123");

        verify(orderService).updateStatus("order-123", OrderStatusEnum.FAILED);
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void processPaymentPropagatesServerErrorsForKafkaRetry() {
        var service = paymentServiceReturning(HttpStatus.INTERNAL_SERVER_ERROR);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(org.springframework.web.reactive.function.client.WebClientResponseException.class);

        verifyNoInteractions(kafkaTemplate, orderService);
    }

    @Test
    void processPaymentPropagatesUnexpectedTransportFailures() {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.error(new IllegalStateException("connection reset")));
        var service = new PaymentService("http://payment.test", builder, kafkaTemplate, orderService);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("connection reset");

        verifyNoInteractions(kafkaTemplate, orderService);
    }

    private PaymentService paymentServiceReturning(HttpStatus status) {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.just(
                        ClientResponse.create(status).body("payment response").build()
                ));
        return new PaymentService("http://payment.test", builder, kafkaTemplate, orderService);
    }
}