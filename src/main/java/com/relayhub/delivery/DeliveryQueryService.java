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
                        d.created_at,
                        d.updated_at,
                        o.status AS outbox_status
                    FROM deliveries d
                    LEFT JOIN outbox_messages o
                      ON o.aggregate_type = 'DELIVERY'
                     AND o.aggregate_id = d.delivery_id
                     AND o.message_type = 'DELIVERY_REQUESTED'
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
                LEFT JOIN outbox_messages o
                  ON o.aggregate_type = 'DELIVERY'
                 AND o.aggregate_id = d.delivery_id
                 AND o.message_type = 'DELIVERY_REQUESTED'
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
            rs.getString("outbox_status"),
            SqlTimestamps.instant(rs, "created_at"),
            SqlTimestamps.instant(rs, "updated_at"),
            attempts
        );
    }

    private static Integer nullableInt(ResultSet rs, String column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }
}
