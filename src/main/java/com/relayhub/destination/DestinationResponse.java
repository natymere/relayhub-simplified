package com.relayhub.destination;

import java.util.List;
import java.util.UUID;

public record DestinationResponse(
    UUID destinationId,
    String name,
    String mockPath,
    String url,
    List<String> eventTypes,
    String signingVersion,
    boolean enabled
) {
    static DestinationResponse from(DestinationRecord destination) {
        return new DestinationResponse(
            destination.destinationId(),
            destination.name(),
            destination.mockPath(),
            destination.url(),
            destination.eventTypes(),
            destination.signingVersion(),
            destination.enabled()
        );
    }
}
