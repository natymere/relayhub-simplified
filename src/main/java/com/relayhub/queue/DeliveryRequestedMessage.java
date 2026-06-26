package com.relayhub.queue;

import java.time.Instant;
import java.util.UUID;

public record DeliveryRequestedMessage(
    int messageVersion,
    UUID eventId,
    UUID destinationId,
    UUID deliveryId,
    Instant createdAt
) {
    public static final String TOPIC = "relayhub.delivery.requested.v1";
}
