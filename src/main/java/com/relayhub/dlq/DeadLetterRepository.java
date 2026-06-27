package com.relayhub.dlq;

import java.time.Instant;
import java.util.UUID;
import org.jdbi.v3.core.Handle;
import org.springframework.stereotype.Repository;

@Repository
public class DeadLetterRepository {
    public DeadLetterRecord createForDelivery(
        Handle handle,
        UUID deliveryId,
        String reasonCode,
        int attemptCount,
        Instant createdAt
    ) {
        return handle.createQuery("""
                INSERT INTO dead_letters (
                    dead_letter_id,
                    source_type,
                    delivery_id,
                    reason_code,
                    attempt_count,
                    created_at
                )
                VALUES (
                    :deadLetterId,
                    'DELIVERY',
                    :deliveryId,
                    :reasonCode,
                    :attemptCount,
                    :createdAt
                )
                ON CONFLICT (delivery_id) WHERE delivery_id IS NOT NULL
                DO UPDATE SET delivery_id = EXCLUDED.delivery_id
                RETURNING *
                """)
            .bind("deadLetterId", UUID.randomUUID())
            .bind("deliveryId", deliveryId)
            .bind("reasonCode", reasonCode)
            .bind("attemptCount", attemptCount)
            .bind("createdAt", createdAt)
            .map((rs, ctx) -> new DeadLetterRecord(
                rs.getObject("dead_letter_id", UUID.class),
                rs.getString("source_type"),
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("invalid_message_id", UUID.class),
                rs.getString("reason_code"),
                (Integer) rs.getObject("attempt_count"),
                rs.getTimestamp("created_at").toInstant()
            ))
            .one();
    }

    public DeadLetterRecord createForInvalidMessage(
        Handle handle,
        InvalidKafkaMessageRecord invalidMessage,
        Instant createdAt
    ) {
        return handle.createQuery("""
                INSERT INTO dead_letters (
                    dead_letter_id,
                    source_type,
                    invalid_message_id,
                    reason_code,
                    created_at
                )
                VALUES (
                    :deadLetterId,
                    'KAFKA_MESSAGE',
                    :invalidMessageId,
                    :reasonCode,
                    :createdAt
                )
                ON CONFLICT (invalid_message_id) WHERE invalid_message_id IS NOT NULL
                DO UPDATE SET invalid_message_id = EXCLUDED.invalid_message_id
                RETURNING *
                """)
            .bind("deadLetterId", UUID.randomUUID())
            .bind("invalidMessageId", invalidMessage.invalidMessageId())
            .bind("reasonCode", invalidMessage.reasonCode())
            .bind("createdAt", createdAt)
            .map((rs, ctx) -> new DeadLetterRecord(
                rs.getObject("dead_letter_id", UUID.class),
                rs.getString("source_type"),
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("invalid_message_id", UUID.class),
                rs.getString("reason_code"),
                (Integer) rs.getObject("attempt_count"),
                rs.getTimestamp("created_at").toInstant()
            ))
            .one();
    }
}
