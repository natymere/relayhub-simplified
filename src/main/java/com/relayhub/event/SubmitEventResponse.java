package com.relayhub.event;

import com.relayhub.delivery.DeliverySummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SubmitEventResponse(
    UUID eventId,
    UUID tenantId,
    String eventType,
    String status,
    Instant createdAt,
    List<DeliverySummary> deliveries,
    boolean idempotentReplay
) {
    static SubmitEventResponse from(EventStatusResponse status, boolean idempotentReplay) {
        return new SubmitEventResponse(
            status.eventId(),
            status.tenantId(),
            status.eventType(),
            status.status(),
            status.createdAt(),
            status.deliveries(),
            idempotentReplay
        );
    }
}
