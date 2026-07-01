package com.relayhub.retry;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import java.time.Instant;
import java.sql.Timestamp;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class RetrySchedulerIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    RetryRepository retryRepository;

    /**
     * Verifies that only due retries return to PENDING and create one logical next-attempt outbox message.
     * This matters because scheduling must be time-correct, restart-safe, and idempotent under repeated scans.
     */
    @Test
    void enqueuesOnlyDueRetriesAndCreatesOneLogicalNextAttemptMessage() {
        Instant now = Instant.now();
        UUID due = insertRetryWaiting("due", now.minusSeconds(1));
        UUID future = insertRetryWaiting("future", now.plusSeconds(60));

        assertThat(retryRepository.enqueueDue(now, 10)).isEqualTo(1);
        assertThat(retryRepository.enqueueDue(now, 10)).isZero();

        assertThat(status(due)).isEqualTo("PENDING");
        assertThat(status(future)).isEqualTo("RETRY_WAITING");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM outbox_messages WHERE logical_dedupe_key = ?",
            Integer.class,
            "delivery-requested:" + due + ":attempt:2"
        )).isEqualTo(1);
    }

    private UUID insertRetryWaiting(String suffix, Instant nextAttemptAt) {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, ?, ?, ?, '["retry.test"]'::jsonb, 'v1')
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
                VALUES (?, ?, ?, ?, 'retry.test', '{"retry":true}'::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId
        );
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id, event_id, destination_id, status, attempt_count, next_attempt_at,
                    destination_url, signing_version, payload, payload_hash, receiver_idempotency_key
                )
                VALUES (?, ?, ?, 'RETRY_WAITING', 1, ?, ?, 'v1', '{"retry":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            Timestamp.from(nextAttemptAt),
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
