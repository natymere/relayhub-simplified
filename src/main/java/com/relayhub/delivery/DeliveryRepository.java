package com.relayhub.delivery;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.jdbi.v3.core.Handle;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryRepository {
    private final Jdbi jdbi;

    public DeliveryRepository(Jdbi jdbi) {
        this.jdbi = jdbi;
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
}
