package com.relayhub.delivery;

import com.relayhub.dlq.DeadLetterRecord;
import com.relayhub.dlq.DeadLetterRepository;
import com.relayhub.outbox.OutboxRepository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jdbi.v3.core.Handle;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryRepository {
    private final Jdbi jdbi;
    private final DeadLetterRepository deadLetterRepository;
    private final OutboxRepository outboxRepository;

    public DeliveryRepository(
        Jdbi jdbi,
        DeadLetterRepository deadLetterRepository,
        OutboxRepository outboxRepository
    ) {
        this.jdbi = jdbi;
        this.deadLetterRepository = deadLetterRepository;
        this.outboxRepository = outboxRepository;
    }

    public Optional<ClaimedDelivery> claimPending(
        UUID deliveryId,
        String workerId,
        UUID lockToken,
        Instant lockExpiresAt
    ) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                UPDATE deliveries
                SET status = 'IN_PROGRESS',
                    locked_by = :workerId,
                    lock_token = :lockToken,
                    lock_expires_at = :lockExpiresAt,
                    version = version + 1,
                    updated_at = now()
                WHERE delivery_id = :deliveryId
                  AND status = 'PENDING'
                  AND lock_token IS NULL
                RETURNING delivery_id, lock_token, version
                """)
            .bind("deliveryId", deliveryId)
            .bind("workerId", workerId)
            .bind("lockToken", lockToken)
            .bind("lockExpiresAt", lockExpiresAt)
            .map((rs, ctx) -> new ClaimedDelivery(
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("lock_token", UUID.class),
                rs.getLong("version")
            ))
            .findOne());
    }

    public int completeClaimedDelivery(
        UUID deliveryId,
        UUID lockToken,
        long expectedVersion,
        String terminalStatus
    ) {
        return jdbi.withHandle(handle -> handle.createUpdate("""
                UPDATE deliveries
                SET status = :terminalStatus,
                    locked_by = NULL,
                    lock_token = NULL,
                    lock_expires_at = NULL,
                    version = version + 1,
                    updated_at = now()
                WHERE delivery_id = :deliveryId
                  AND lock_token = :lockToken
                  AND version = :expectedVersion
                  AND status = 'IN_PROGRESS'
                """)
            .bind("deliveryId", deliveryId)
            .bind("lockToken", lockToken)
            .bind("expectedVersion", expectedVersion)
            .bind("terminalStatus", terminalStatus)
            .execute());
    }

    public Optional<StartedDeliveryAttempt> startAttempt(
        UUID deliveryId,
        String workerId,
        UUID lockToken,
        Instant lockExpiresAt,
        Instant startedAt
    ) {
        return jdbi.inTransaction(handle -> startAttempt(handle, deliveryId, workerId, lockToken, lockExpiresAt, startedAt));
    }

    public Optional<String> findStatus(UUID deliveryId) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT status
                FROM deliveries
                WHERE delivery_id = :deliveryId
                """)
            .bind("deliveryId", deliveryId)
            .mapTo(String.class)
            .findOne());
    }

    public Optional<Boolean> messageIdentityMatches(UUID deliveryId, UUID eventId, UUID destinationId) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT event_id = :eventId AND destination_id = :destinationId AS matches
                FROM deliveries
                WHERE delivery_id = :deliveryId
                """)
            .bind("deliveryId", deliveryId)
            .bind("eventId", eventId)
            .bind("destinationId", destinationId)
            .mapTo(Boolean.class)
            .findOne());
    }

    public int completeAttempt(
        StartedDeliveryAttempt attempt,
        String deliveryStatus,
        String attemptStatus,
        Integer httpStatus,
        String errorClass,
        String errorMessage,
        Instant finishedAt
    ) {
        return jdbi.inTransaction(handle -> {
            int deliveryRows = handle.createUpdate("""
                    UPDATE deliveries
                    SET status = :deliveryStatus,
                        locked_by = NULL,
                        lock_token = NULL,
                        lock_expires_at = NULL,
                        version = version + 1,
                        updated_at = :finishedAt
                    WHERE delivery_id = :deliveryId
                      AND lock_token = :lockToken
                      AND version = :expectedVersion
                      AND status = 'IN_PROGRESS'
                    """)
                .bind("deliveryStatus", deliveryStatus)
                .bind("finishedAt", finishedAt)
                .bind("deliveryId", attempt.deliveryId())
                .bind("lockToken", attempt.lockToken())
                .bind("expectedVersion", attempt.version())
                .execute();
            if (deliveryRows == 0) {
                return 0;
            }

            int attemptRows = handle.createUpdate("""
                    UPDATE delivery_attempts
                    SET status = :attemptStatus,
                        finished_at = :finishedAt,
                        http_status = :httpStatus,
                        error_class = :errorClass,
                        error_message = :errorMessage
                    WHERE attempt_id = :attemptId
                      AND delivery_id = :deliveryId
                      AND status = 'RUNNING'
                    """)
                .bind("attemptStatus", attemptStatus)
                .bind("finishedAt", finishedAt)
                .bind("httpStatus", httpStatus)
                .bind("errorClass", errorClass)
                .bind("errorMessage", errorMessage)
                .bind("attemptId", attempt.attemptId())
                .bind("deliveryId", attempt.deliveryId())
                .execute();
            if (attemptRows != 1) {
                throw new IllegalStateException("attempt completion was not fenced to one running attempt");
            }
            return deliveryRows;
        });
    }

    public int completeRetryableAttempt(
        StartedDeliveryAttempt attempt,
        Integer httpStatus,
        String errorClass,
        String errorMessage,
        Instant nextAttemptAt,
        Instant finishedAt
    ) {
        return jdbi.inTransaction(handle -> {
            int deliveryRows = handle.createUpdate("""
                    UPDATE deliveries
                    SET status = 'RETRY_WAITING',
                        next_attempt_at = :nextAttemptAt,
                        locked_by = NULL,
                        lock_token = NULL,
                        lock_expires_at = NULL,
                        version = version + 1,
                        updated_at = :finishedAt
                    WHERE delivery_id = :deliveryId
                      AND lock_token = :lockToken
                      AND version = :expectedVersion
                      AND status = 'IN_PROGRESS'
                    """)
                .bind("nextAttemptAt", nextAttemptAt)
                .bind("finishedAt", finishedAt)
                .bind("deliveryId", attempt.deliveryId())
                .bind("lockToken", attempt.lockToken())
                .bind("expectedVersion", attempt.version())
                .execute();
            if (deliveryRows == 0) {
                return 0;
            }
            completeAttemptRow(
                handle,
                attempt,
                "FAILED_RETRYABLE",
                httpStatus,
                errorClass,
                errorMessage,
                finishedAt
            );
            return 1;
        });
    }

    public int completeTerminalAttempt(
        StartedDeliveryAttempt attempt,
        String deliveryStatus,
        String attemptStatus,
        Integer httpStatus,
        String errorClass,
        String errorMessage,
        String deadLetterReason,
        Instant finishedAt
    ) {
        return jdbi.inTransaction(handle -> {
            Optional<DeliveryIdentity> identity = handle.createQuery("""
                    UPDATE deliveries
                    SET status = :deliveryStatus,
                        next_attempt_at = NULL,
                        locked_by = NULL,
                        lock_token = NULL,
                        lock_expires_at = NULL,
                        version = version + 1,
                        updated_at = :finishedAt
                    WHERE delivery_id = :deliveryId
                      AND lock_token = :lockToken
                      AND version = :expectedVersion
                      AND status = 'IN_PROGRESS'
                    RETURNING event_id, destination_id
                    """)
                .bind("deliveryStatus", deliveryStatus)
                .bind("finishedAt", finishedAt)
                .bind("deliveryId", attempt.deliveryId())
                .bind("lockToken", attempt.lockToken())
                .bind("expectedVersion", attempt.version())
                .map((rs, ctx) -> new DeliveryIdentity(
                    rs.getObject("event_id", UUID.class),
                    rs.getObject("destination_id", UUID.class)
                ))
                .findOne();
            if (identity.isEmpty()) {
                return 0;
            }
            completeAttemptRow(
                handle,
                attempt,
                attemptStatus,
                httpStatus,
                errorClass,
                errorMessage,
                finishedAt
            );
            DeadLetterRecord deadLetter = deadLetterRepository.createForDelivery(
                handle,
                attempt.deliveryId(),
                deadLetterReason,
                attempt.attemptNumber(),
                finishedAt
            );
            outboxRepository.insertDeadLettered(handle, deadLetter, null);
            return 1;
        });
    }

    public int recoverExpired(Instant now, int batchSize, int maxAttempts) {
        return jdbi.inTransaction(handle -> {
            List<ExpiredDelivery> expired = handle.createQuery("""
                    SELECT delivery_id, event_id, destination_id, attempt_count
                    FROM deliveries
                    WHERE status = 'IN_PROGRESS'
                      AND lock_expires_at <= :now
                    ORDER BY lock_expires_at, delivery_id
                    FOR UPDATE SKIP LOCKED
                    LIMIT :batchSize
                    """)
                .bind("now", now)
                .bind("batchSize", batchSize)
                .map((rs, ctx) -> new ExpiredDelivery(
                    rs.getObject("delivery_id", UUID.class),
                    rs.getObject("event_id", UUID.class),
                    rs.getObject("destination_id", UUID.class),
                    rs.getInt("attempt_count")
                ))
                .list();

            for (ExpiredDelivery delivery : expired) {
                handle.createUpdate("""
                        UPDATE delivery_attempts
                        SET status = 'ABANDONED',
                            finished_at = :now,
                            error_class = 'LEASE_EXPIRED',
                            error_message = 'worker lease expired before durable completion'
                        WHERE delivery_id = :deliveryId
                          AND status = 'RUNNING'
                        """)
                    .bind("deliveryId", delivery.deliveryId())
                    .bind("now", now)
                    .execute();

                if (delivery.attemptCount() < maxAttempts) {
                    handle.createUpdate("""
                            UPDATE deliveries
                            SET status = 'PENDING',
                                next_attempt_at = NULL,
                                locked_by = NULL,
                                lock_token = NULL,
                                lock_expires_at = NULL,
                                version = version + 1,
                                updated_at = :now
                            WHERE delivery_id = :deliveryId
                              AND status = 'IN_PROGRESS'
                              AND lock_expires_at <= :now
                            """)
                        .bind("deliveryId", delivery.deliveryId())
                        .bind("now", now)
                        .execute();
                    outboxRepository.insertDeliveryRequested(
                        handle,
                        delivery.eventId(),
                        delivery.destinationId(),
                        delivery.deliveryId(),
                        delivery.attemptCount() + 1,
                        now
                    );
                } else {
                    handle.createUpdate("""
                            UPDATE deliveries
                            SET status = 'DEAD_LETTERED',
                                next_attempt_at = NULL,
                                locked_by = NULL,
                                lock_token = NULL,
                                lock_expires_at = NULL,
                                version = version + 1,
                                updated_at = :now
                            WHERE delivery_id = :deliveryId
                              AND status = 'IN_PROGRESS'
                              AND lock_expires_at <= :now
                            """)
                        .bind("deliveryId", delivery.deliveryId())
                        .bind("now", now)
                        .execute();
                    DeadLetterRecord deadLetter = deadLetterRepository.createForDelivery(
                        handle,
                        delivery.deliveryId(),
                        "LEASE_EXPIRED_RETRY_EXHAUSTED",
                        delivery.attemptCount(),
                        now
                    );
                    outboxRepository.insertDeadLettered(handle, deadLetter, null);
                }
            }
            return expired.size();
        });
    }

    private Optional<StartedDeliveryAttempt> startAttempt(
        Handle handle,
        UUID deliveryId,
        String workerId,
        UUID lockToken,
        Instant lockExpiresAt,
        Instant startedAt
    ) {
        UUID attemptId = UUID.randomUUID();
        Optional<StartedDeliveryAttempt> claimed = handle.createQuery("""
                UPDATE deliveries
                SET status = 'IN_PROGRESS',
                    locked_by = :workerId,
                    lock_token = :lockToken,
                    lock_expires_at = :lockExpiresAt,
                    attempt_count = attempt_count + 1,
                    version = version + 1,
                    updated_at = :startedAt
                WHERE delivery_id = :deliveryId
                  AND status = 'PENDING'
                  AND lock_token IS NULL
                RETURNING
                    delivery_id,
                    attempt_count AS attempt_number,
                    lock_token,
                    version,
                    destination_url,
                    payload::text AS payload,
                    receiver_idempotency_key,
                    signing_version
                """)
            .bind("deliveryId", deliveryId)
            .bind("workerId", workerId)
            .bind("lockToken", lockToken)
            .bind("lockExpiresAt", lockExpiresAt)
            .bind("startedAt", startedAt)
            .map((rs, ctx) -> new StartedDeliveryAttempt(
                rs.getObject("delivery_id", UUID.class),
                attemptId,
                rs.getInt("attempt_number"),
                rs.getObject("lock_token", UUID.class),
                rs.getLong("version"),
                rs.getString("destination_url"),
                rs.getString("payload"),
                rs.getString("receiver_idempotency_key"),
                rs.getString("signing_version")
            ))
            .findOne();

        if (claimed.isEmpty()) {
            return Optional.empty();
        }

        StartedDeliveryAttempt attempt = claimed.get();
        handle.createUpdate("""
                INSERT INTO delivery_attempts (
                    attempt_id,
                    delivery_id,
                    attempt_number,
                    status,
                    started_at
                )
                VALUES (
                    :attemptId,
                    :deliveryId,
                    :attemptNumber,
                    'RUNNING',
                    :startedAt
                )
                """)
            .bind("attemptId", attempt.attemptId())
            .bind("deliveryId", attempt.deliveryId())
            .bind("attemptNumber", attempt.attemptNumber())
            .bind("startedAt", startedAt)
            .execute();
        return claimed;
    }

    private static void completeAttemptRow(
        Handle handle,
        StartedDeliveryAttempt attempt,
        String attemptStatus,
        Integer httpStatus,
        String errorClass,
        String errorMessage,
        Instant finishedAt
    ) {
        int attemptRows = handle.createUpdate("""
                UPDATE delivery_attempts
                SET status = :attemptStatus,
                    finished_at = :finishedAt,
                    http_status = :httpStatus,
                    error_class = :errorClass,
                    error_message = :errorMessage
                WHERE attempt_id = :attemptId
                  AND delivery_id = :deliveryId
                  AND status = 'RUNNING'
                """)
            .bind("attemptStatus", attemptStatus)
            .bind("finishedAt", finishedAt)
            .bind("httpStatus", httpStatus)
            .bind("errorClass", errorClass)
            .bind("errorMessage", errorMessage)
            .bind("attemptId", attempt.attemptId())
            .bind("deliveryId", attempt.deliveryId())
            .execute();
        if (attemptRows != 1) {
            throw new IllegalStateException("attempt completion was not fenced to one running attempt");
        }
    }

    private record DeliveryIdentity(UUID eventId, UUID destinationId) {
    }
}
