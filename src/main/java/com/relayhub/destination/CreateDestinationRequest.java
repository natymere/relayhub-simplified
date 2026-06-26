package com.relayhub.destination;

import java.util.List;

public record CreateDestinationRequest(
    String name,
    String mockPath,
    List<String> eventTypes,
    String secretRef,
    String secretVersion,
    String signingVersion,
    Boolean enabled
) {
}
