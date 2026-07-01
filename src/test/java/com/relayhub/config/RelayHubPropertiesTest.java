package com.relayhub.config;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class RelayHubPropertiesTest {
    /**
     * Verifies that a coherent set of bounded runtime properties can construct the typed configuration.
     * This matters because validation must reject unsafe settings without preventing a valid application startup.
     */
    @Test
    void validConfigurationIsAccepted() {
        assertThatCode(() -> valid(null, null, null, null, null)).doesNotThrowAnyException();
    }

    /**
     * Verifies that zero or negative bounds fail fast and identify the offending property.
     * This matters because an invalid timeout or capacity must be diagnosed at startup, not during live processing.
     */
    @Test
    void rejectsNonPositiveBoundsWithPropertyName() {
        assertThatThrownBy(() -> valid(
            new RelayHubProperties.Http(0, 5_000),
            null,
            null,
            null,
            null
        ))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("relayhub.http.connect-timeout-ms");
    }

    /**
     * Verifies that a delivery lease outlives the configured HTTP connection-plus-read boundary.
     * This matters because another worker must not recover the lease while the original HTTP attempt can still be active.
     */
    @Test
    void rejectsDeliveryLeaseShorterThanHttpBoundary() {
        assertThatThrownBy(() -> valid(
            null,
            null,
            new RelayHubProperties.Delivery("worker", 6_000, 2, 10, 5_000, 250, 10),
            null,
            null
        ))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("relayhub.delivery.lease-timeout-ms");
    }

    /**
     * Verifies that an outbox lease outlives the maximum broker send wait.
     * This matters because two publishers must not concurrently own one message while the first publish is unresolved.
     */
    @Test
    void rejectsOutboxLeaseShorterThanBrokerSendBoundary() {
        assertThatThrownBy(() -> valid(
            null,
            new RelayHubProperties.Outbox(250, 10, 10_000, 10_000, 1_000),
            null,
            null,
            null
        ))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("relayhub.outbox.lease-timeout-ms");
    }

    /**
     * Verifies that one Kafka poll cannot return more records than the bounded local executor can reserve.
     * This matters because every fetched record must remain explicitly tracked rather than becoming unbounded in-memory work.
     */
    @Test
    void rejectsKafkaPollBatchLargerThanLocalCapacity() {
        assertThatThrownBy(() -> valid(
            null,
            null,
            null,
            null,
            new RelayHubProperties.Kafka("localhost:9092", "group", 250, 13, 2_000)
        ))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("relayhub.kafka.max-poll-records");
    }

    /**
     * Verifies that retry maximum delay cannot be lower than its initial delay.
     * This matters because an incoherent backoff range would make retry timing unpredictable and misleading.
     */
    @Test
    void rejectsRetryMaximumBelowBaseDelay() {
        assertThatThrownBy(() -> valid(
            null,
            null,
            null,
            new RelayHubProperties.Retry(3, 1_000, 999, 250, 10),
            null
        ))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("relayhub.retry.max-delay-ms");
    }

    private static RelayHubProperties valid(
        RelayHubProperties.Http http,
        RelayHubProperties.Outbox outbox,
        RelayHubProperties.Delivery delivery,
        RelayHubProperties.Retry retry,
        RelayHubProperties.Kafka kafka
    ) {
        return new RelayHubProperties(
            http == null ? new RelayHubProperties.Http(2_000, 5_000) : http,
            new RelayHubProperties.MockReceiver("http://localhost:8080", 0),
            new RelayHubProperties.Queue(true),
            kafka == null
                ? new RelayHubProperties.Kafka("localhost:9092", "group", 250, 10, 2_000)
                : kafka,
            outbox == null
                ? new RelayHubProperties.Outbox(250, 10, 30_000, 10_000, 1_000)
                : outbox,
            delivery == null
                ? new RelayHubProperties.Delivery("worker", 30_000, 2, 10, 5_000, 250, 10)
                : delivery,
            retry == null
                ? new RelayHubProperties.Retry(3, 1_000, 30_000, 250, 10)
                : retry,
            new RelayHubProperties.Observability(1_000)
        );
    }
}
