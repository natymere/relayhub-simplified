package com.relayhub.delivery;

public record DeliveryProcessingResult(
    boolean durableDisposition,
    String outcome
) {
    public static DeliveryProcessingResult completed(String outcome) {
        return new DeliveryProcessingResult(true, outcome);
    }

    public static DeliveryProcessingResult skipped(String status) {
        return new DeliveryProcessingResult(true, "SKIPPED_" + status);
    }

    public static DeliveryProcessingResult notDurable(String outcome) {
        return new DeliveryProcessingResult(false, outcome);
    }
}
