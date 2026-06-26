package com.relayhub.event;

import java.time.Instant;
import java.util.UUID;

record InboundEventRecord(
    UUID eventId,
    UUID tenantId,
    String idempotencyKey,
    String requestHash,
    String eventType,
    String payload,
    String status,
    Instant createdAt
) {
}
