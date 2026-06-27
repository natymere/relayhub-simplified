package com.relayhub.queue;

import java.time.Instant;
import java.util.UUID;

public record DeliveryDeadLetteredMessage(
    int messageVersion,
    UUID deadLetterId,
    String sourceType,
    UUID deliveryId,
    UUID invalidMessageId,
    String reasonCode,
    String sourceTopic,
    Integer sourcePartition,
    Long sourceOffset,
    Instant createdAt
) {
    public static final String TOPIC = "relayhub.delivery.deadlettered.v1";
}
