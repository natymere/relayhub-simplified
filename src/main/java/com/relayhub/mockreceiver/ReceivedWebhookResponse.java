package com.relayhub.mockreceiver;

import java.time.Instant;

public record ReceivedWebhookResponse(
    String path,
    String receiverIdempotencyKey,
    String signingVersion,
    String deliveryStatusVisible,
    int runningAttemptsVisible,
    Instant receivedAt
) {
    static ReceivedWebhookResponse from(ReceivedWebhook webhook) {
        return new ReceivedWebhookResponse(
            webhook.path(),
            webhook.receiverIdempotencyKey(),
            webhook.signingVersion(),
            webhook.deliveryStatusVisible(),
            webhook.runningAttemptsVisible(),
            webhook.receivedAt()
        );
    }
}
