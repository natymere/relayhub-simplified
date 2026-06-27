package com.relayhub.delivery;

import java.time.Instant;
import java.util.UUID;

public record DeadLetterSummaryResponse(
    UUID deadLetterId,
    String reasonCode,
    Integer attemptCount,
    Instant createdAt
) {
}
