package com.relayhub.retry;

import java.util.UUID;

record DueRetry(
    UUID deliveryId,
    UUID eventId,
    UUID destinationId,
    int nextAttemptNumber
) {
}
