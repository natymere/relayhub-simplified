package com.relayhub.delivery;

import com.relayhub.shared.NotFoundException;
import com.relayhub.shared.SqlTimestamps;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Service;

@Service
public class DeliveryQueryService {
    private final Jdbi jdbi;

    public DeliveryQueryService(Jdbi jdbi) {
        this.jdbi = jdbi;
    }

    public DeliveryStatusResponse getDelivery(UUID deliveryId) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                    SELECT
                        d.delivery_id,
                        d.event_id,
                        d.destination_id,
                        d.status,
                        d.destination_url,
                        d.payload_hash,
                        d.receiver_idempotency_key,
                        d.attempt_count,
                        d.next_attempt_at,
                        d.created_at,
                        d.updated_at,
                        o.status AS outbox_status,
                        dl.dead_letter_id,
                        dl.reason_code AS dead_letter_reason_code,
                        dl.attempt_count AS dead_letter_attempt_count,
                        dl.created_at AS dead_letter_created_at
                    FROM deliveries d
                    LEFT JOIN LATERAL (
                        SELECT status
                        FROM outbox_messages
                        WHERE aggregate_type = 'DELIVERY'
                          AND aggregate_id = d.delivery_id
                          AND message_type = 'DELIVERY_REQUESTED'
                        ORDER BY created_at DESC, outbox_id DESC
                        LIMIT 1
                    ) o ON true
                    LEFT JOIN dead_letters dl
                      ON dl.delivery_id = d.delivery_id
                    WHERE d.delivery_id = :deliveryId
                    """)
                .bind("deliveryId", deliveryId)
                .map((rs, ctx) -> mapDelivery(rs, attempts(deliveryId)))
                .findOne()
                .orElseThrow(() -> new NotFoundException("delivery was not found")));
    }

    public List<DeliverySummary> findSummariesForEvent(org.jdbi.v3.core.Handle handle, UUID eventId) {
        return handle.createQuery("""
                SELECT
                    d.delivery_id,
                    d.destination_id,
                    d.status,
                    o.status AS outbox_status
                FROM deliveries d
                LEFT JOIN LATERAL (
                    SELECT status
                    FROM outbox_messages
                    WHERE aggregate_type = 'DELIVERY'
                      AND aggregate_id = d.delivery_id
                      AND message_type = 'DELIVERY_REQUESTED'
                    ORDER BY created_at DESC, outbox_id DESC
                    LIMIT 1
                ) o ON true
                WHERE d.event_id = :eventId
                ORDER BY d.created_at, d.delivery_id
                """)
            .bind("eventId", eventId)
            .map((rs, ctx) -> new DeliverySummary(
                rs.getObject("delivery_id", UUID.class),
                rs.getObject("destination_id", UUID.class),
                rs.getString("status"),
                rs.getString("outbox_status")
            ))
            .list();
    }

    private List<DeliveryAttemptResponse> attempts(UUID deliveryId) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT *
                FROM delivery_attempts
                WHERE delivery_id = :deliveryId
                ORDER BY attempt_number
                """)
            .bind("deliveryId", deliveryId)
            .map((rs, ctx) -> new DeliveryAttemptResponse(
                rs.getObject("attempt_id", UUID.class),
                rs.getInt("attempt_number"),
                rs.getString("status"),
                SqlTimestamps.instant(rs, "started_at"),
                SqlTimestamps.instant(rs, "finished_at"),
                nullableInt(rs, "http_status"),
                rs.getString("error_class")
            ))
            .list());
    }

    private static DeliveryStatusResponse mapDelivery(
        ResultSet rs,
        List<DeliveryAttemptResponse> attempts
    ) throws SQLException {
        return new DeliveryStatusResponse(
            rs.getObject("delivery_id", UUID.class),
            rs.getObject("event_id", UUID.class),
            rs.getObject("destination_id", UUID.class),
            rs.getString("status"),
            rs.getString("destination_url"),
            rs.getString("payload_hash"),
            rs.getString("receiver_idempotency_key"),
            rs.getInt("attempt_count"),
            SqlTimestamps.instant(rs, "next_attempt_at"),
            rs.getString("outbox_status"),
            deadLetter(rs),
            SqlTimestamps.instant(rs, "created_at"),
            SqlTimestamps.instant(rs, "updated_at"),
            attempts
        );
    }

    private static DeadLetterSummaryResponse deadLetter(ResultSet rs) throws SQLException {
        UUID deadLetterId = rs.getObject("dead_letter_id", UUID.class);
        if (deadLetterId == null) {
            return null;
        }
        return new DeadLetterSummaryResponse(
            deadLetterId,
            rs.getString("dead_letter_reason_code"),
            nullableInt(rs, "dead_letter_attempt_count"),
            SqlTimestamps.instant(rs, "dead_letter_created_at")
        );
    }

    private static Integer nullableInt(ResultSet rs, String column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }
}
