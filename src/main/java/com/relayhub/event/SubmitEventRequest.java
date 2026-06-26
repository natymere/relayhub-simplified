package com.relayhub.event;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

public record SubmitEventRequest(
    UUID tenantId,
    String idempotencyKey,
    String eventType,
    JsonNode payload
) {
}
