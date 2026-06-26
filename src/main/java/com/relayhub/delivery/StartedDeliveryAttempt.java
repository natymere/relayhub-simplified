package com.relayhub.delivery;

import java.util.UUID;

public record StartedDeliveryAttempt(
    UUID deliveryId,
    UUID attemptId,
    int attemptNumber,
    UUID lockToken,
    long version,
    String destinationUrl,
    String payload,
    String receiverIdempotencyKey,
    String signingVersion
) {
}
