package com.relayhub.dlq;

import java.time.Instant;
import java.util.UUID;

public record DeadLetterRecord(
    UUID deadLetterId,
    String sourceType,
    UUID deliveryId,
    UUID invalidMessageId,
    String reasonCode,
    Integer attemptCount,
    Instant createdAt
) {
}
