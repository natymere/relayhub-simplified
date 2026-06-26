package com.relayhub.outbox;

import java.util.UUID;

public record OutboxMessage(
    UUID outboxId,
    UUID lockToken,
    String topic,
    String kafkaKey,
    String payload
) {
}
