package com.relayhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class DeliveryLeaseRecoveryIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    DeliveryRepository repository;

    /**
     * Verifies that an expired running attempt becomes ABANDONED and is requeued with its original snapshot and receiver key.
     * This matters because crash recovery may retry an ambiguous external effect but must preserve evidence and idempotency.
     */
    @Test
    void expiredAttemptIsAbandonedAndImmediatelyReenqueuedWithStableSnapshot() {
        UUID deliveryId = insertPendingDelivery("recover", 0);
        Instant now = Instant.now();
        StartedDeliveryAttempt stale = repository.startAttempt(
            deliveryId,
            "crashed-worker",
            UUID.randomUUID(),
            now.minusSeconds(1),
            now.minusSeconds(31)
        ).orElseThrow();
        String keyBefore = jdbc.queryForObject(
            "SELECT receiver_idempotency_key FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        );

        assertThat(repository.recoverExpired(now, 10, 3)).isEqualTo(1);

        assertThat(status(deliveryId)).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject(
            "SELECT status FROM delivery_attempts WHERE attempt_id = ?",
            String.class,
            stale.attemptId()
        )).isEqualTo("ABANDONED");
        assertThat(jdbc.queryForObject(
            "SELECT receiver_idempotency_key FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo(keyBefore);
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM outbox_messages WHERE logical_dedupe_key = ?",
            Integer.class,
            "delivery-requested:" + deliveryId + ":attempt:2"
        )).isEqualTo(1);
        assertThat(repository.completeAttempt(
            stale,
            "SUCCEEDED",
            "SUCCEEDED",
            204,
            null,
            null,
            now.plusSeconds(1)
        )).isZero();
    }

    /**
     * Verifies that an expired final attempt dead-letters while an unexpired lease remains untouched.
     * This matters because recovery must respect both the retry bound and valid ownership held by another worker.
     */
    @Test
    void expiredFinalAttemptIsDeadLetteredAndNonExpiredAttemptIsUntouched() {
        Instant now = Instant.now();
        UUID exhausted = insertPendingDelivery("exhausted", 2);
        repository.startAttempt(
            exhausted,
            "crashed-worker",
            UUID.randomUUID(),
            now.minusSeconds(1),
            now.minusSeconds(31)
        ).orElseThrow();
        UUID active = insertPendingDelivery("active", 0);
        repository.startAttempt(
            active,
            "active-worker",
            UUID.randomUUID(),
            now.plusSeconds(60),
            now
        ).orElseThrow();

        assertThat(repository.recoverExpired(now, 10, 3)).isEqualTo(1);

        assertThat(status(exhausted)).isEqualTo("DEAD_LETTERED");
        assertThat(status(active)).isEqualTo("IN_PROGRESS");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM dead_letters WHERE delivery_id = ?",
            Integer.class,
            exhausted
        )).isEqualTo(1);
    }

    private UUID insertPendingDelivery(String suffix, int attemptCount) {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, ?, ?, ?, '["lease.test"]'::jsonb, 'v1')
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
                VALUES (?, ?, ?, ?, 'lease.test', '{"lease":true}'::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId
        );
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id, event_id, destination_id, attempt_count, destination_url,
                    signing_version, payload, payload_hash, receiver_idempotency_key
                )
                VALUES (?, ?, ?, ?, ?, 'v1', '{"lease":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            attemptCount,
            "http://localhost:18080/mock/" + suffix,
            "hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );
        return deliveryId;
    }

    private String status(UUID deliveryId) {
        return jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        );
    }
}
