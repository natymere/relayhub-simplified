package com.relayhub.destination;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record DestinationRecord(
    UUID destinationId,
    String name,
    String mockPath,
    String url,
    List<String> eventTypes,
    String secretRef,
    String secretVersion,
    String signingVersion,
    boolean enabled,
    Instant createdAt,
    Instant updatedAt
) {
}
