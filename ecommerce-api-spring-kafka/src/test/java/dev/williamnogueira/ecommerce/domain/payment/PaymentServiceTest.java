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
    private PaymentAttemptRepository paymentAttemptRepository;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        orderService = mock(OrderService.class);
        paymentAttemptRepository = mock(PaymentAttemptRepository.class);
        when(paymentAttemptRepository.claim(anyString())).thenReturn(PaymentAttemptStatus.PROCESSING);
    }

    @Test
    void processPaymentPublishesResponseAndPersistsAuthorization() {
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).claim("order-123");
        verify(paymentAttemptRepository).markAuthorized("order-123");
        verify(kafkaTemplate).send(PAYMENT_RESPONSE_TOPIC, "order-123");
        verifyNoInteractions(orderService);
    }

    @Test
    void processPaymentRepublishesConfirmationForPreviouslyAuthorizedAttempt() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(false);
        when(paymentAttemptRepository.findStatus("order-123")).thenReturn(PaymentAttemptStatus.AUTHORIZED);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(kafkaTemplate).send(PAYMENT_RESPONSE_TOPIC, "order-123");
        verifyNoInteractions(orderService);
    }

    @Test
    void processPaymentMarksAttemptAndOrderDeclinedForClientError() {
        var service = paymentServiceReturning(HttpStatus.BAD_REQUEST);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).markDeclined("order-123");
        verify(orderService).updateStatus("order-123", OrderStatusEnum.FAILED);
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void processPaymentMarksOutcomeUnknownAndPropagatesServerErrors() {
        var service = paymentServiceReturning(HttpStatus.INTERNAL_SERVER_ERROR);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(org.springframework.web.reactive.function.client.WebClientResponseException.class);

        verify(paymentAttemptRepository).markUnknown("order-123");
        verifyNoInteractions(kafkaTemplate, orderService);
    }

    @Test
    void processPaymentMarksOutcomeUnknownAndPropagatesTransportFailures() {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.error(new IllegalStateException("connection reset")));
        var service = new PaymentService("http://payment.test", builder, kafkaTemplate,
                orderService, paymentAttemptRepository);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("connection reset");

        verify(paymentAttemptRepository).markUnknown("order-123");
        verifyNoInteractions(kafkaTemplate, orderService);
    }

    @Test
    void processPaymentSkipsDuplicateInFlightOrUnknownAttempt() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(PaymentAttemptStatus.UNKNOWN);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).claim("order-123");
        verifyNoInteractions(kafkaTemplate, orderService);
    }

    @Test
    void processPaymentRepublishesConfirmationForPreviouslyAuthorizedAttempt() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(PaymentAttemptStatus.AUTHORIZED);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(kafkaTemplate).send(PAYMENT_RESPONSE_TOPIC, "order-123");
        verify(paymentAttemptRepository, never()).markAuthorized("order-123");
        verifyNoInteractions(orderService);
    }

    private PaymentService paymentServiceReturning(HttpStatus status) {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.just(
                        ClientResponse.create(status).body("payment response").build()
                ));
        return new PaymentService("http://payment.test", builder, kafkaTemplate,
                orderService, paymentAttemptRepository);
    }
}
