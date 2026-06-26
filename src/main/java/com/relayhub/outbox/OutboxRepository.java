package com.relayhub.outbox;

import com.relayhub.shared.SqlTimestamps;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {
    private final Jdbi jdbi;

    public OutboxRepository(Jdbi jdbi) {
        this.jdbi = jdbi;
    }

    public Optional<OutboxMessage> claimNextDue(
        String publisherId,
        UUID lockToken,
        Instant now,
        Instant lockExpiresAt
    ) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                UPDATE outbox_messages
                SET locked_by = :publisherId,
                    lock_token = :lockToken,
                    lock_expires_at = :lockExpiresAt,
                    publish_attempt_count = publish_attempt_count + 1,
                    updated_at = :now
                WHERE outbox_id = (
                    SELECT outbox_id
                    FROM outbox_messages
                    WHERE status = 'PENDING'
                      AND next_publish_at <= :now
                      AND (
                          lock_token IS NULL
                          OR lock_expires_at <= :now
                      )
                    ORDER BY created_at, outbox_id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                RETURNING outbox_id, lock_token, topic, kafka_key, payload::text AS payload
                """)
            .bind("publisherId", publisherId)
            .bind("lockToken", lockToken)
            .bind("lockExpiresAt", lockExpiresAt)
            .bind("now", now)
            .map((rs, ctx) -> new OutboxMessage(
                rs.getObject("outbox_id", UUID.class),
                rs.getObject("lock_token", UUID.class),
                rs.getString("topic"),
                rs.getString("kafka_key"),
                rs.getString("payload")
            ))
            .findOne());
    }

    public int markPublished(UUID outboxId, UUID lockToken, Instant now) {
        return jdbi.withHandle(handle -> handle.createUpdate("""
                UPDATE outbox_messages
                SET status = 'PUBLISHED',
                    locked_by = NULL,
                    lock_token = NULL,
                    lock_expires_at = NULL,
                    updated_at = :now
                WHERE outbox_id = :outboxId
                  AND lock_token = :lockToken
                  AND status = 'PENDING'
                """)
            .bind("outboxId", outboxId)
            .bind("lockToken", lockToken)
            .bind("now", now)
            .execute());
    }

    public int releaseAfterFailure(UUID outboxId, UUID lockToken, Instant nextPublishAt, Instant now) {
        return jdbi.withHandle(handle -> handle.createUpdate("""
                UPDATE outbox_messages
                SET locked_by = NULL,
                    lock_token = NULL,
                    lock_expires_at = NULL,
                    next_publish_at = :nextPublishAt,
                    updated_at = :now
                WHERE outbox_id = :outboxId
                  AND lock_token = :lockToken
                  AND status = 'PENDING'
                """)
            .bind("outboxId", outboxId)
            .bind("lockToken", lockToken)
            .bind("nextPublishAt", nextPublishAt)
            .bind("now", now)
            .execute());
    }

    public Optional<Instant> nextDueAt() {
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT min(next_publish_at) AS next_due_at
                FROM outbox_messages
                WHERE status = 'PENDING'
                  AND lock_token IS NULL
                """)
            .map((rs, ctx) -> SqlTimestamps.instant(rs, "next_due_at"))
            .findOne());
    }
}
