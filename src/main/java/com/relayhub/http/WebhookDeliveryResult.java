package com.relayhub.http;

public record WebhookDeliveryResult(
    int httpStatus,
    boolean successful
) {
}
