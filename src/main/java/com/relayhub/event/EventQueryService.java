package com.relayhub.event;

import com.relayhub.delivery.DeliveryQueryService;
import com.relayhub.delivery.DeliverySummary;
import com.relayhub.shared.NotFoundException;
import com.relayhub.shared.SqlTimestamps;
import java.util.List;
import java.util.UUID;
import org.jdbi.v3.core.Handle;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Service;

@Service
public class EventQueryService {
    private final Jdbi jdbi;
    private final DeliveryQueryService deliveryQueryService;

    public EventQueryService(Jdbi jdbi, DeliveryQueryService deliveryQueryService) {
        this.jdbi = jdbi;
        this.deliveryQueryService = deliveryQueryService;
    }

    public EventStatusResponse getEvent(UUID eventId) {
        return jdbi.withHandle(handle -> getEvent(handle, eventId));
    }

    public EventStatusResponse getEvent(Handle handle, UUID eventId) {
        return handle.createQuery("""
                SELECT *
                FROM inbound_events
                WHERE event_id = :eventId
                """)
            .bind("eventId", eventId)
            .map((rs, ctx) -> {
                List<DeliverySummary> deliveries = deliveryQueryService.findSummariesForEvent(handle, eventId);
                return new EventStatusResponse(
                    rs.getObject("event_id", UUID.class),
                    rs.getObject("tenant_id", UUID.class),
                    rs.getString("event_type"),
                    rs.getString("status"),
                    SqlTimestamps.instant(rs, "created_at"),
                    deliveries
                );
            })
            .findOne()
            .orElseThrow(() -> new NotFoundException("event was not found"));
    }
}
