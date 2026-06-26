package com.relayhub.delivery;

import java.util.UUID;

public record DeliverySummary(
    UUID deliveryId,
    UUID destinationId,
    String status,
    String outboxStatus
) {
}
