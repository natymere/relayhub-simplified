package com.relayhub.outbox;

import com.relayhub.dlq.DeadLetterRecord;
import com.relayhub.dlq.InvalidKafkaMessageRecord;
import com.relayhub.queue.DeliveryDeadLetteredMessage;
import com.relayhub.queue.DeliveryRequestedMessage;
import com.relayhub.shared.SqlTimestamps;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.jdbi.v3.core.Handle;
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

    public int insertDeliveryRequested(
        Handle handle,
        UUID eventId,
        UUID destinationId,
        UUID deliveryId,
        int nextAttemptNumber,
        Instant createdAt
    ) {
        return handle.createUpdate("""
                INSERT INTO outbox_messages (
                    outbox_id,
                    logical_dedupe_key,
                    message_type,
                    aggregate_type,
                    aggregate_id,
                    topic,
                    kafka_key,
                    payload,
                    created_at,
                    updated_at
                )
                VALUES (
                    :outboxId,
                    :logicalDedupeKey,
                    'DELIVERY_REQUESTED',
                    'DELIVERY',
                    :deliveryId,
                    :topic,
                    :kafkaKey,
                    jsonb_build_object(
                        'messageVersion', 1,
                        'eventId', CAST(:eventId AS uuid),
                        'destinationId', CAST(:destinationId AS uuid),
                        'deliveryId', CAST(:deliveryId AS uuid),
                        'createdAt', CAST(:createdAt AS timestamptz)
                    ),
                    :createdAt,
                    :createdAt
                )
                ON CONFLICT (logical_dedupe_key) DO NOTHING
                """)
            .bind("outboxId", UUID.randomUUID())
            .bind("logicalDedupeKey", "delivery-requested:" + deliveryId + ":attempt:" + nextAttemptNumber)
            .bind("eventId", eventId)
            .bind("destinationId", destinationId)
            .bind("deliveryId", deliveryId)
            .bind("topic", DeliveryRequestedMessage.TOPIC)
            .bind("kafkaKey", deliveryId.toString())
            .bind("createdAt", createdAt)
            .execute();
    }

    public int insertDeadLettered(
        Handle handle,
        DeadLetterRecord deadLetter,
        InvalidKafkaMessageRecord invalidMessage
    ) {
        boolean deliverySource = deadLetter.deliveryId() != null;
        String logicalDedupeKey = deliverySource
            ? "delivery-deadlettered:" + deadLetter.deliveryId()
            : "kafka-invalid:" + invalidMessage.sourceTopic()
                + ":" + invalidMessage.sourcePartition()
                + ":" + invalidMessage.sourceOffset()
                + ":deadlettered";
        String kafkaKey = deliverySource
            ? deadLetter.deliveryId().toString()
            : invalidMessage.sourceTopic() + "-" + invalidMessage.sourcePartition() + "-" + invalidMessage.sourceOffset();

        return handle.createUpdate("""
                INSERT INTO outbox_messages (
                    outbox_id,
                    logical_dedupe_key,
                    message_type,
                    aggregate_type,
                    aggregate_id,
                    topic,
                    kafka_key,
                    payload,
                    created_at,
                    updated_at
                )
                VALUES (
                    :outboxId,
                    :logicalDedupeKey,
                    'DELIVERY_DEADLETTERED',
                    :aggregateType,
                    :aggregateId,
                    :topic,
                    :kafkaKey,
                    jsonb_strip_nulls(jsonb_build_object(
                        'messageVersion', 1,
                        'deadLetterId', CAST(:deadLetterId AS uuid),
                        'sourceType', CAST(:sourceType AS text),
                        'deliveryId', CAST(:deliveryId AS uuid),
                        'invalidMessageId', CAST(:invalidMessageId AS uuid),
                        'reasonCode', CAST(:reasonCode AS text),
                        'sourceTopic', CAST(:sourceTopic AS text),
                        'sourcePartition', CAST(:sourcePartition AS integer),
                        'sourceOffset', CAST(:sourceOffset AS bigint),
                        'createdAt', CAST(:createdAt AS timestamptz)
                    )),
                    :createdAt,
                    :createdAt
                )
                ON CONFLICT (logical_dedupe_key) DO NOTHING
                """)
            .bind("outboxId", UUID.randomUUID())
            .bind("logicalDedupeKey", logicalDedupeKey)
            .bind("aggregateType", deliverySource ? "DELIVERY" : "INVALID_KAFKA_MESSAGE")
            .bind("aggregateId", deliverySource ? deadLetter.deliveryId() : deadLetter.invalidMessageId())
            .bind("topic", DeliveryDeadLetteredMessage.TOPIC)
            .bind("kafkaKey", kafkaKey)
            .bind("deadLetterId", deadLetter.deadLetterId())
            .bind("sourceType", deadLetter.sourceType())
            .bind("deliveryId", deadLetter.deliveryId())
            .bind("invalidMessageId", deadLetter.invalidMessageId())
            .bind("reasonCode", deadLetter.reasonCode())
            .bind("sourceTopic", invalidMessage == null ? null : invalidMessage.sourceTopic())
            .bind("sourcePartition", invalidMessage == null ? null : invalidMessage.sourcePartition())
            .bind("sourceOffset", invalidMessage == null ? null : invalidMessage.sourceOffset())
            .bind("createdAt", deadLetter.createdAt())
            .execute();
    }
}
