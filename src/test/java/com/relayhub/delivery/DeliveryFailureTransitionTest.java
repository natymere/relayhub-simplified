package com.relayhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class DeliveryFailureTransitionTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    DeliveryRepository repository;

    /**
     * Verifies that a retryable result atomically closes the attempt, clears ownership, and persists the next retry time.
     * This matters because a crash must not leave retry scheduling detached from the durable delivery transition.
     */
    @Test
    void retryableCompletionPersistsRetryTimeAndClearsLeaseAtomically() {
        UUID deliveryId = insertPendingDelivery("retryable");
        Instant now = Instant.now();
        StartedDeliveryAttempt attempt = repository.startAttempt(
            deliveryId,
            "worker",
            UUID.randomUUID(),
            now.plusSeconds(30),
            now
        ).orElseThrow();
        Instant nextAttemptAt = now.plusSeconds(10);

        assertThat(repository.completeRetryableAttempt(
            attempt,
            503,
            "HTTP_RETRYABLE",
            "receiver returned HTTP 503",
            nextAttemptAt,
            now.plusMillis(20)
        )).isEqualTo(1);

        assertThat(jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo("RETRY_WAITING");
        assertThat(jdbc.queryForObject(
            "SELECT next_attempt_at FROM deliveries WHERE delivery_id = ?",
            Instant.class,
            deliveryId
        )).isEqualTo(nextAttemptAt);
        assertThat(jdbc.queryForObject(
            "SELECT status FROM delivery_attempts WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo("FAILED_RETRYABLE");
    }

    /**
     * Verifies that a permanent failure creates one terminal delivery, dead-letter row, and logical DLQ outbox obligation.
     * This matters because terminal failure evidence must be inspectable and publication must remain idempotent.
     */
    @Test
    void permanentCompletionCreatesOneDeadLetterAndOneLogicalOutboxMessage() {
        UUID deliveryId = insertPendingDelivery("permanent");
        Instant now = Instant.now();
        StartedDeliveryAttempt attempt = repository.startAttempt(
            deliveryId,
            "worker",
            UUID.randomUUID(),
            now.plusSeconds(30),
            now
        ).orElseThrow();

        assertThat(repository.completeTerminalAttempt(
            attempt,
            "FAILED_PERMANENT",
            "FAILED_PERMANENT",
            400,
            "HTTP_PERMANENT",
            "receiver returned HTTP 400",
            "HTTP_400",
            now.plus(1, ChronoUnit.SECONDS)
        )).isEqualTo(1);

        assertThat(jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo("FAILED_PERMANENT");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM dead_letters WHERE delivery_id = ?",
            Integer.class,
            deliveryId
        )).isEqualTo(1);
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM outbox_messages WHERE logical_dedupe_key = ?",
            Integer.class,
            "delivery-deadlettered:" + deliveryId
        )).isEqualTo(1);
    }

    private UUID insertPendingDelivery(String suffix) {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, ?, ?, ?, '["test.event"]'::jsonb, 'v1')
                """,
            destinationId,
            "destination-" + suffix,
            "/mock/" + suffix,
            "http://localhost:18080/mock/" + suffix
        );
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id, tenant_id, idempotency_key, request_hash, event_type, payload
                )
                VALUES (?, ?, ?, ?, 'test.event', '{"test":true}'::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId
        );
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id, event_id, destination_id, destination_url, signing_version,
                    payload, payload_hash, receiver_idempotency_key
                )
                VALUES (?, ?, ?, ?, 'v1', '{"test":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            "http://localhost:18080/mock/" + suffix,
            "hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );
        return deliveryId;
    }
}
