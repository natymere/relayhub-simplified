package com.relayhub.delivery;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record DeliveryStatusResponse(
    UUID deliveryId,
    UUID eventId,
    UUID destinationId,
    String status,
    String destinationUrl,
    String payloadHash,
    String receiverIdempotencyKey,
    String outboxStatus,
    Instant createdAt,
    Instant updatedAt,
    List<DeliveryAttemptResponse> attempts
) {
}
