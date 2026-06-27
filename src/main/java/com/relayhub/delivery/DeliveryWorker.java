package com.relayhub.delivery;

import com.relayhub.http.WebhookDeliveryRequest;
import com.relayhub.http.WebhookDeliveryResult;
import com.relayhub.http.WebhookHttpClient;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class DeliveryWorker {
    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);

    private final DeliveryRepository deliveryRepository;
    private final WebhookHttpClient webhookHttpClient;
    private final Clock clock;
    private final String workerId;
    private final Duration leaseTimeout;

    public DeliveryWorker(
        DeliveryRepository deliveryRepository,
        WebhookHttpClient webhookHttpClient,
        Clock clock,
        @Value("${relayhub.delivery.worker-id}") String workerId,
        @Value("${relayhub.delivery.lease-timeout-ms}") long leaseTimeoutMs
    ) {
        this.deliveryRepository = deliveryRepository;
        this.webhookHttpClient = webhookHttpClient;
        this.clock = clock;
        this.workerId = workerId;
        this.leaseTimeout = Duration.ofMillis(leaseTimeoutMs);
    }

    public DeliveryProcessingResult process(UUID deliveryId) {
        Instant now = clock.instant();
        Optional<StartedDeliveryAttempt> started = deliveryRepository.startAttempt(
            deliveryId,
            workerId,
            UUID.randomUUID(),
            now.plus(leaseTimeout),
            now
        );

        if (started.isEmpty()) {
            Optional<String> status = deliveryRepository.findStatus(deliveryId);
            if (status.isEmpty()) {
                return DeliveryProcessingResult.notDurable("MISSING_DELIVERY");
            }
            return DeliveryProcessingResult.skipped(status.get());
        }

        StartedDeliveryAttempt attempt = started.get();
        WebhookDeliveryResult result;
        try {
            result = webhookHttpClient.deliver(new WebhookDeliveryRequest(
                attempt.destinationUrl(),
                attempt.payload(),
                attempt.receiverIdempotencyKey(),
                attempt.signingVersion()
            ));
        } catch (RuntimeException exception) {
            if (!complete(
                attempt,
                "FAILED_PERMANENT",
                "FAILED_PERMANENT",
                null,
                "HTTP_EXCEPTION",
                safeMessage(exception)
            )) {
                return DeliveryProcessingResult.completed("LOST_LEASE");
            }
            return DeliveryProcessingResult.completed("FAILED_PERMANENT");
        }

        if (result.successful()) {
            if (!complete(attempt, "SUCCEEDED", "SUCCEEDED", result.httpStatus(), null, null)) {
                return DeliveryProcessingResult.completed("LOST_LEASE");
            }
            return DeliveryProcessingResult.completed("SUCCEEDED");
        }
        if (!complete(
            attempt,
            "FAILED_PERMANENT",
            "FAILED_PERMANENT",
            result.httpStatus(),
            "HTTP_NON_2XX",
            "receiver returned HTTP " + result.httpStatus()
        )) {
            return DeliveryProcessingResult.completed("LOST_LEASE");
        }
        return DeliveryProcessingResult.completed("FAILED_PERMANENT");
    }

    private boolean complete(
        StartedDeliveryAttempt attempt,
        String deliveryStatus,
        String attemptStatus,
        Integer httpStatus,
        String errorClass,
        String errorMessage
    ) {
        int updated = deliveryRepository.completeAttempt(
            attempt,
            deliveryStatus,
            attemptStatus,
            httpStatus,
            errorClass,
            errorMessage,
            clock.instant()
        );
        if (updated == 0) {
            log.warn("delivery lease was lost before attempt completion deliveryId={}", attempt.deliveryId());
            return false;
        }
        return true;
    }

    private static String safeMessage(RuntimeException exception) {
        String message = exception.getMessage();
        if (message == null || message.isBlank()) {
            return exception.getClass().getSimpleName();
        }
        return message.length() <= 200 ? message : message.substring(0, 200);
    }
}
