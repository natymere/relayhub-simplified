package com.relayhub.mockreceiver;

import java.time.Instant;

public record ReceivedWebhook(
    String path,
    String body,
    String receiverIdempotencyKey,
    String signingVersion,
    String deliveryStatusVisible,
    int runningAttemptsVisible,
    Instant receivedAt
) {
}
