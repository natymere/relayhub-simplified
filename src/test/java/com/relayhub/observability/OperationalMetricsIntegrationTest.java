package com.relayhub.observability;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class OperationalMetricsIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    OperationalMetrics operationalMetrics;

    @Autowired
    MeterRegistry meterRegistry;

    /**
     * Verifies that database-backed backlog gauges reflect authoritative PostgreSQL rows.
     * This matters because operators must measure durable work rather than infer it from process-local counters.
     */
    @Test
    void databaseBacklogGaugesReflectAuthoritativeState() {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, 'metrics', '/mock/metrics', 'http://localhost:18080/mock/metrics',
                        '["metrics.test"]'::jsonb, 'v1')
                """, destinationId);
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id, tenant_id, idempotency_key, request_hash, event_type, payload
                )
                VALUES (?, ?, ?, ?, 'metrics.test', '{"safe":true}'::jsonb)
                """, eventId, UUID.randomUUID(), "idem-" + eventId, "hash-" + eventId);
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id, event_id, destination_id, destination_url, signing_version,
                    payload, payload_hash, receiver_idempotency_key
                )
                VALUES (?, ?, ?, 'http://localhost:18080/mock/metrics', 'v1',
                        '{"safe":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            "hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );
        jdbc.update("""
                INSERT INTO outbox_messages (
                    outbox_id, logical_dedupe_key, message_type, aggregate_type, aggregate_id,
                    topic, kafka_key, payload
                )
                VALUES (?, ?, 'DELIVERY_REQUESTED', 'DELIVERY', ?,
                        'relayhub.delivery.requested.v1', ?, '{}'::jsonb)
                """,
            UUID.randomUUID(),
            "metrics-" + deliveryId,
            deliveryId,
            deliveryId.toString()
        );

        operationalMetrics.refresh();

        assertThat(gauge("relayhub.delivery.pending")).isEqualTo(1.0);
        assertThat(gauge("relayhub.outbox.backlog")).isEqualTo(1.0);
        assertThat(gauge("relayhub.delivery.retry.backlog")).isZero();
        assertThat(gauge("relayhub.deadletters.count")).isZero();
    }

    /**
     * Verifies accepted-event, attempt-duration, and retry-decision meters with normalized bounded outcome tags.
     * This matters because useful telemetry must not create unbounded cardinality or encode tenant/work identifiers.
     */
    @Test
    void processMetricsUseOnlyBoundedOutcomeTags() {
        operationalMetrics.eventAccepted();
        operationalMetrics.attemptCompleted("SUCCEEDED", 1_000_000);
        operationalMetrics.retryDecision("RETRY_WAITING");

        assertThat(meterRegistry.find("relayhub.events.accepted").counter().count()).isGreaterThanOrEqualTo(1);
        assertThat(meterRegistry.find("relayhub.delivery.attempt.duration")
            .tag("outcome", "succeeded")
            .timer()).isNotNull();
        assertThat(meterRegistry.find("relayhub.delivery.retry.decisions")
            .tag("outcome", "retryable")
            .counter()).isNotNull();
    }

    private double gauge(String name) {
        return meterRegistry.find(name).gauge().value();
    }
}
