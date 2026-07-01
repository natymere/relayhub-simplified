package com.relayhub.observability;

public record OperationalSnapshot(
    long pendingDeliveries,
    long oldestPendingAgeSeconds,
    long retryBacklog,
    long outboxBacklog,
    long deadLetterCount
) {
}
