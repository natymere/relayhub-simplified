package com.relayhub.event;

import com.relayhub.delivery.DeliverySummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record EventStatusResponse(
    UUID eventId,
    UUID tenantId,
    String eventType,
    String status,
    Instant createdAt,
    List<DeliverySummary> deliveries
) {
}
