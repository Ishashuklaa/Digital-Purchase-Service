package dev.williamnogueira.ecommerce.domain.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class PaymentServiceTest {

    private PaymentAttemptRepository paymentAttemptRepository;

    @BeforeEach
    void setUp() {
        paymentAttemptRepository = mock(PaymentAttemptRepository.class);
        when(paymentAttemptRepository.claim(anyString())).thenReturn(PaymentAttemptStatus.CLAIMED);
    }

    @Test
    void processPaymentPersistsAuthorizationAndQueuesConfirmation() {
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).claim("order-123");
        verify(paymentAttemptRepository).markAuthorizedAndEnqueueConfirmation("order-123");
    }

    @Test
    void processPaymentAtomicallyMarksAttemptDeclinedAndOrderFailedForClientError() {
        var service = paymentServiceReturning(HttpStatus.BAD_REQUEST);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).markDeclinedAndFailOrder("order-123");
        verify(paymentAttemptRepository, never()).markUnknown("order-123");
    }

    @Test
    void processPaymentMarksOutcomeUnknownAndPropagatesServerErrors() {
        var service = paymentServiceReturning(HttpStatus.INTERNAL_SERVER_ERROR);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(org.springframework.web.reactive.function.client.WebClientResponseException.class);

        verify(paymentAttemptRepository).markUnknown("order-123");
    }

    @Test
    void processPaymentMarksOutcomeUnknownAndPropagatesTransportFailures() {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.error(new IllegalStateException("connection reset")));
        var service = new PaymentService("http://payment.test", builder, paymentAttemptRepository);

        assertThatThrownBy(() -> service.processPayment("order-123"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("connection reset");

        verify(paymentAttemptRepository).markUnknown("order-123");
    }

    @Test
    void processPaymentSkipsDuplicateDeliveryWhileAttemptIsProcessing() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(PaymentAttemptStatus.PROCESSING);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).claim("order-123");
        verify(paymentAttemptRepository, never()).markAuthorizedAndEnqueueConfirmation(anyString());
    }

    @Test
    void processPaymentDoesNotCallProviderAgainForAlreadyAuthorizedAttempt() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(PaymentAttemptStatus.AUTHORIZED);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository).claim("order-123");
        verify(paymentAttemptRepository, never()).markAuthorizedAndEnqueueConfirmation(anyString());
    }

    @Test
    void processPaymentDoesNotRetryUnknownOutcome() {
        when(paymentAttemptRepository.claim("order-123")).thenReturn(PaymentAttemptStatus.UNKNOWN);
        var service = paymentServiceReturning(HttpStatus.OK);

        service.processPayment("order-123");

        verify(paymentAttemptRepository, never()).markUnknown(anyString());
    }

    private PaymentService paymentServiceReturning(HttpStatus status) {
        WebClient.Builder builder = WebClient.builder()
                .baseUrl("http://payment.test")
                .exchangeFunction(request -> Mono.just(
                        ClientResponse.create(status).body("payment response").build()
                ));
        return new PaymentService("http://payment.test", builder, paymentAttemptRepository);
    }
}
