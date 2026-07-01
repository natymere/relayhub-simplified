package com.relayhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.relayhub.PostgresSpringBootTest;
import com.relayhub.outbox.OutboxMessage;
import com.relayhub.outbox.OutboxRepository;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

class RepositoryInvariantTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    DeliveryRepository deliveryRepository;

    @Autowired
    OutboxRepository outboxRepository;

    /**
     * Verifies that Flyway can create the required durable schema on an empty PostgreSQL database.
     * This matters because every repository invariant depends on a repeatable clean installation.
     */
    @Test
    void cleanDatabaseMigrates() {
        Integer migrations = jdbc.queryForObject(
            "SELECT count(*) FROM flyway_schema_history WHERE version IN ('1', '2') AND success = true",
            Integer.class
        );

        assertThat(migrations).isEqualTo(2);
    }

    /**
     * Verifies database constraints for retry state and the single-RUNNING-attempt invariant.
     * This matters because concurrent writers must not create contradictory ownership or retry evidence.
     */
    @Test
    void retryStateAndSingleRunningAttemptAreConstrained() {
        Fixture fixture = insertFixture("retry-state.invoice.created");

        assertThatThrownBy(() -> jdbc.update("""
                UPDATE deliveries
                SET status = 'RETRY_WAITING'
                WHERE delivery_id = ?
                """, fixture.deliveryId()))
            .isInstanceOf(DataAccessException.class);

        Instant now = Instant.now();
        StartedDeliveryAttempt attempt = deliveryRepository.startAttempt(
            fixture.deliveryId(),
            "worker-a",
            UUID.randomUUID(),
            now.plusSeconds(30),
            now
        ).orElseThrow();

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO delivery_attempts (
                    attempt_id, delivery_id, attempt_number, status, started_at
                )
                VALUES (?, ?, 2, 'RUNNING', ?)
                """, UUID.randomUUID(), fixture.deliveryId(), now))
            .isInstanceOf(DataAccessException.class);

        assertThat(attempt.attemptNumber()).isEqualTo(1);
    }

    /**
     * Verifies that invalid delivery statuses, non-positive attempt numbers, and duplicate numbers are rejected.
     * This matters because delivery status and attempt order are authoritative audit history.
     */
    @Test
    void deliveryStatusAndAttemptNumberingAreConstrained() {
        Fixture fixture = insertFixture("constraints.invoice.created");

        assertThatThrownBy(() -> insertDelivery(UUID.randomUUID(), fixture.eventId(), fixture.destinationId(), "UNKNOWN"))
            .isInstanceOf(DataAccessException.class);

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO delivery_attempts (attempt_id, delivery_id, attempt_number, status)
                VALUES (?, ?, 0, 'RUNNING')
                """, UUID.randomUUID(), fixture.deliveryId()))
            .isInstanceOf(DataAccessException.class);

        jdbc.update("""
                INSERT INTO delivery_attempts (attempt_id, delivery_id, attempt_number, status)
                VALUES (?, ?, 1, 'RUNNING')
                """, UUID.randomUUID(), fixture.deliveryId());

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO delivery_attempts (attempt_id, delivery_id, attempt_number, status)
                VALUES (?, ?, 1, 'RUNNING')
                """, UUID.randomUUID(), fixture.deliveryId()))
            .isInstanceOf(DataAccessException.class);
    }

    /**
     * Verifies that completion succeeds only with the current lease token and version.
     * This matters because recovered or superseded workers must not overwrite the valid owner's result.
     */
    @Test
    void deliveryLeaseCompletionIsFencedByTokenAndVersion() {
        Fixture fixture = insertFixture("lease.invoice.created");
        UUID lockToken = UUID.randomUUID();

        ClaimedDelivery claimed = deliveryRepository.claimPending(
            fixture.deliveryId(),
            "worker-a",
            lockToken,
            Instant.now().plus(5, ChronoUnit.MINUTES)
        ).orElseThrow();

        assertThat(deliveryRepository.claimPending(
            fixture.deliveryId(),
            "worker-b",
            UUID.randomUUID(),
            Instant.now().plus(5, ChronoUnit.MINUTES)
        )).isEmpty();

        assertThat(deliveryRepository.completeClaimedDelivery(
            fixture.deliveryId(),
            UUID.randomUUID(),
            claimed.version(),
            "SUCCEEDED"
        )).isZero();

        assertThat(deliveryRepository.completeClaimedDelivery(
            fixture.deliveryId(),
            lockToken,
            claimed.version() + 1,
            "SUCCEEDED"
        )).isZero();

        assertThat(deliveryRepository.completeClaimedDelivery(
            fixture.deliveryId(),
            lockToken,
            claimed.version(),
            "SUCCEEDED"
        )).isEqualTo(1);
    }

    /**
     * Verifies that completion from a stale attempt updates neither the delivery nor its running evidence.
     * This matters because token/version fencing must make late worker results harmless.
     */
    @Test
    void staleAttemptCompletionUpdatesZeroRows() {
        Fixture fixture = insertFixture("stale-completion.invoice.created");
        Instant now = Instant.now();
        StartedDeliveryAttempt attempt = deliveryRepository.startAttempt(
            fixture.deliveryId(),
            "worker-a",
            UUID.randomUUID(),
            now.plus(5, ChronoUnit.MINUTES),
            now
        ).orElseThrow();

        jdbc.update("""
                UPDATE deliveries
                SET status = 'PENDING',
                    locked_by = NULL,
                    lock_token = NULL,
                    lock_expires_at = NULL,
                    version = version + 1
                WHERE delivery_id = ?
                """, fixture.deliveryId());

        int updated = deliveryRepository.completeAttempt(
            attempt,
            "SUCCEEDED",
            "SUCCEEDED",
            204,
            null,
            null,
            now.plus(1, ChronoUnit.SECONDS)
        );

        assertThat(updated).isZero();
        assertThat(jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            fixture.deliveryId()
        )).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject(
            "SELECT status FROM delivery_attempts WHERE attempt_id = ?",
            String.class,
            attempt.attemptId()
        )).isEqualTo("RUNNING");
    }

    /**
     * Verifies that PostgreSQL rejects two outbox rows for the same logical publication obligation.
     * This matters because retries may repeat transactions but must not create duplicate logical events.
     */
    @Test
    void outboxLogicalDedupeKeyIsUnique() {
        Fixture fixture = insertFixture("outbox.invoice.created");
        String dedupeKey = "delivery-requested:" + fixture.deliveryId();

        insertOutboxMessage(UUID.randomUUID(), fixture.deliveryId(), dedupeKey);

        assertThatThrownBy(() -> insertOutboxMessage(UUID.randomUUID(), fixture.deliveryId(), dedupeKey))
            .isInstanceOf(DataAccessException.class);
    }

    /**
     * Verifies that a publisher crash after broker acknowledgement leaves the outbox row reclaimable.
     * This matters because at-least-once publication may duplicate transport but must not lose the obligation.
     */
    @Test
    void outboxCrashAfterBrokerAckLeavesRepublishableObligation() {
        Fixture fixture = insertFixture("outbox-crash.invoice.created");
        UUID outboxId = UUID.randomUUID();
        insertOutboxMessage(outboxId, fixture.deliveryId(), "delivery-requested:" + fixture.deliveryId());

        Instant now = Instant.now();
        OutboxMessage firstClaim = outboxRepository.claimNextDue(
            "publisher-a",
            UUID.randomUUID(),
            now,
            now.plus(1, ChronoUnit.MINUTES)
        ).orElseThrow();

        assertThat(firstClaim.outboxId()).isEqualTo(outboxId);

        assertThat(outboxRepository.claimNextDue(
            "publisher-b",
            UUID.randomUUID(),
            now.plus(30, ChronoUnit.SECONDS),
            now.plus(2, ChronoUnit.MINUTES)
        )).isEmpty();

        OutboxMessage reclaimed = outboxRepository.claimNextDue(
            "publisher-b",
            UUID.randomUUID(),
            now.plus(61, ChronoUnit.SECONDS),
            now.plus(3, ChronoUnit.MINUTES)
        ).orElseThrow();

        assertThat(reclaimed.outboxId()).isEqualTo(outboxId);
        assertThat(jdbc.queryForObject(
            "SELECT status FROM outbox_messages WHERE outbox_id = ?",
            String.class,
            outboxId
        )).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject(
            "SELECT publish_attempt_count FROM outbox_messages WHERE outbox_id = ?",
            Integer.class,
            outboxId
        )).isEqualTo(2);
    }

    private Fixture insertFixture(String eventType) {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id,
                    name,
                    mock_path,
                    url,
                    event_types,
                    signing_version
                )
                VALUES (?, ?, ?, ?, ?::jsonb, 'v1')
                """,
            destinationId,
            "destination-" + destinationId,
            "/mock/" + destinationId,
            "http://localhost:18080/mock/" + destinationId,
            "[\"" + eventType + "\"]"
        );
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    event_type,
                    payload
                )
                VALUES (?, ?, ?, ?, ?, ?::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId,
            eventType,
            "{\"fixture\":true}"
        );
        insertDelivery(deliveryId, eventId, destinationId, "PENDING");
        return new Fixture(eventId, destinationId, deliveryId);
    }

    private void insertDelivery(UUID deliveryId, UUID eventId, UUID destinationId, String status) {
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id,
                    event_id,
                    destination_id,
                    status,
                    destination_url,
                    signing_version,
                    payload,
                    payload_hash,
                    receiver_idempotency_key
                )
                VALUES (?, ?, ?, ?, ?, 'v1', ?::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            status,
            "http://localhost:18080/mock/" + destinationId,
            "{\"fixture\":true}",
            "payload-hash-" + deliveryId,
            "receiver-key-" + deliveryId
        );
    }

    private void insertOutboxMessage(UUID outboxId, UUID deliveryId, String dedupeKey) {
        jdbc.update("""
                INSERT INTO outbox_messages (
                    outbox_id,
                    logical_dedupe_key,
                    message_type,
                    aggregate_type,
                    aggregate_id,
                    topic,
                    kafka_key,
                    payload
                )
                VALUES (
                    ?,
                    ?,
                    'DELIVERY_REQUESTED',
                    'DELIVERY',
                    ?,
                    'relayhub.delivery.requested.v1',
                    ?,
                    ?::jsonb
                )
                """,
            outboxId,
            dedupeKey,
            deliveryId,
            deliveryId.toString(),
            "{\"deliveryId\":\"" + deliveryId + "\"}"
        );
    }

    private record Fixture(UUID eventId, UUID destinationId, UUID deliveryId) {
    }
}
