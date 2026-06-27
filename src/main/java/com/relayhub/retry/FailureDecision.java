package com.relayhub.retry;

public record FailureDecision(
    boolean retryable,
    String reasonCode,
    String errorClass
) {
}
