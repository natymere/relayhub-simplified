package com.relayhub.retry;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.http.WebhookDeliveryResult;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.ResourceAccessException;

class FailureClassifierTest {
    private final FailureClassifier classifier = new FailureClassifier();

    /**
     * Verifies that only the explicitly supported 429 and 503 HTTP statuses retry while 400 and 500 remain permanent.
     * This matters because retry policy must be deliberate rather than retrying every non-success response.
     */
    @Test
    void classifiesOnlyNamedHttpStatusesAsRetryable() {
        assertThat(classifier.classify(new WebhookDeliveryResult(429, false)).retryable()).isTrue();
        assertThat(classifier.classify(new WebhookDeliveryResult(503, false)).retryable()).isTrue();
        assertThat(classifier.classify(new WebhookDeliveryResult(400, false)).retryable()).isFalse();
        assertThat(classifier.classify(new WebhookDeliveryResult(500, false)).retryable()).isFalse();
    }

    /**
     * Verifies retry classification and distinct reason codes for connection refusal and ambiguous timeout.
     * This matters because both may recover, but only timeout may mean the receiver already performed the side effect.
     */
    @Test
    void classifiesConnectionAndTimeoutFailuresAsRetryable() {
        FailureDecision connection = classifier.classify(
            new ResourceAccessException("connect", new ConnectException("refused"))
        );
        FailureDecision timeout = classifier.classify(
            new ResourceAccessException("read", new SocketTimeoutException("timed out"))
        );

        assertThat(connection.retryable()).isTrue();
        assertThat(connection.reasonCode()).isEqualTo("HTTP_CONNECTION_FAILURE");
        assertThat(timeout.retryable()).isTrue();
        assertThat(timeout.reasonCode()).isEqualTo("HTTP_TIMEOUT_AMBIGUOUS");
    }

    /**
     * Verifies that an unexpected client defect is permanent rather than retried automatically.
     * This matters because repeated execution cannot repair a programming/configuration defect and may amplify harm.
     */
    @Test
    void treatsUnexpectedClientFailureAsPermanent() {
        FailureDecision decision = classifier.classify(new IllegalStateException("client defect"));

        assertThat(decision.retryable()).isFalse();
        assertThat(decision.reasonCode()).isEqualTo("HTTP_CLIENT_FAILURE");
    }
}
