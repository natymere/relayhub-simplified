package com.relayhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.relayhub.http.WebhookHttpClient;
import com.relayhub.retry.FailureClassifier;
import com.relayhub.retry.RetryBackoff;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DeliveryWorkerTest {
    /**
     * Verifies that a Kafka message referencing no durable delivery produces a non-committable worker result and no HTTP call.
     * This matters because committing that offset would discard transport evidence for work PostgreSQL cannot yet explain.
     */
    @Test
    void missingDeliveryDoesNotAuthorizeKafkaOffsetCommit() {
        DeliveryRepository repository = mock(DeliveryRepository.class);
        WebhookHttpClient httpClient = mock(WebhookHttpClient.class);
        UUID deliveryId = UUID.randomUUID();
        when(repository.startAttempt(
            eq(deliveryId),
            eq("test-worker"),
            any(UUID.class),
            any(Instant.class),
            any(Instant.class)
        )).thenReturn(Optional.empty());
        when(repository.findStatus(deliveryId)).thenReturn(Optional.empty());
        DeliveryWorker worker = new DeliveryWorker(
            repository,
            httpClient,
            Clock.fixed(Instant.parse("2026-06-27T00:00:00Z"), ZoneOffset.UTC),
            new FailureClassifier(),
            new RetryBackoff(1_000, 30_000),
            "test-worker",
            30_000,
            3
        );

        DeliveryProcessingResult result = worker.process(deliveryId);

        assertThat(result.durableDisposition()).isFalse();
        assertThat(result.outcome()).isEqualTo("MISSING_DELIVERY");
        verify(repository).findStatus(deliveryId);
        verifyNoInteractions(httpClient);
    }
}
