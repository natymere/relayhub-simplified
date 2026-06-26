package com.relayhub.http;

public record WebhookDeliveryRequest(
    String destinationUrl,
    String payload,
    String receiverIdempotencyKey,
    String signingVersion
) {
}
