package com.relayhub.delivery;

import java.util.UUID;

record ExpiredDelivery(
    UUID deliveryId,
    UUID eventId,
    UUID destinationId,
    int attemptCount
) {
}
