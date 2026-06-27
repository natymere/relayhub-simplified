package com.relayhub.dlq;

import java.time.Instant;
import java.util.UUID;

public record InvalidKafkaMessageRecord(
    UUID invalidMessageId,
    String sourceTopic,
    int sourcePartition,
    long sourceOffset,
    String reasonCode,
    Instant createdAt
) {
}
