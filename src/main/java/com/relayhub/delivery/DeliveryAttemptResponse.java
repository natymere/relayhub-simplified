package com.relayhub.delivery;

import java.time.Instant;
import java.util.UUID;

public record DeliveryAttemptResponse(
    UUID attemptId,
    int attemptNumber,
    String status,
    Instant startedAt,
    Instant finishedAt,
    Integer httpStatus,
    String errorClass
) {
}
