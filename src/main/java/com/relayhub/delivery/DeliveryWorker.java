package com.relayhub.delivery;

import com.relayhub.config.RelayHubProperties;
import com.relayhub.http.WebhookDeliveryRequest;
import com.relayhub.http.WebhookDeliveryResult;
import com.relayhub.http.WebhookHttpClient;
import com.relayhub.observability.OperationalMetrics;
import com.relayhub.retry.FailureClassifier;
import com.relayhub.retry.FailureDecision;
import com.relayhub.retry.RetryBackoff;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class DeliveryWorker {
    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);

    private final DeliveryRepository deliveryRepository;
    private final WebhookHttpClient webhookHttpClient;
    private final Clock clock;
    private final FailureClassifier failureClassifier;
    private final RetryBackoff retryBackoff;
    private final String workerId;
    private final Duration leaseTimeout;
    private final int maxAttempts;
    private final OperationalMetrics operationalMetrics;

    @Autowired
    public DeliveryWorker(
        DeliveryRepository deliveryRepository,
        WebhookHttpClient webhookHttpClient,
        Clock clock,
        FailureClassifier failureClassifier,
        RetryBackoff retryBackoff,
        OperationalMetrics operationalMetrics,
        RelayHubProperties properties
    ) {
        this(
            deliveryRepository,
            webhookHttpClient,
            clock,
            failureClassifier,
            retryBackoff,
            operationalMetrics,
            properties.delivery().workerId(),
            properties.delivery().leaseTimeoutMs(),
            properties.retry().maxAttempts()
        );
    }

    public DeliveryWorker(
        DeliveryRepository deliveryRepository,
        WebhookHttpClient webhookHttpClient,
        Clock clock,
        FailureClassifier failureClassifier,
        RetryBackoff retryBackoff,
        String workerId,
        long leaseTimeoutMs,
        int maxAttempts
    ) {
        this(
            deliveryRepository,
            webhookHttpClient,
            clock,
            failureClassifier,
            retryBackoff,
            null,
            workerId,
            leaseTimeoutMs,
            maxAttempts
        );
    }

    private DeliveryWorker(
        DeliveryRepository deliveryRepository,
        WebhookHttpClient webhookHttpClient,
        Clock clock,
        FailureClassifier failureClassifier,
        RetryBackoff retryBackoff,
        OperationalMetrics operationalMetrics,
        String workerId,
        long leaseTimeoutMs,
        int maxAttempts
    ) {
        this.deliveryRepository = deliveryRepository;
        this.webhookHttpClient = webhookHttpClient;
        this.clock = clock;
        this.failureClassifier = failureClassifier;
        this.retryBackoff = retryBackoff;
        this.workerId = workerId;
        this.leaseTimeout = Duration.ofMillis(leaseTimeoutMs);
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("max attempts must be positive");
        }
        this.maxAttempts = maxAttempts;
        this.operationalMetrics = operationalMetrics;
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
        long startedNanos = System.nanoTime();
        WebhookDeliveryResult result;
        try {
            result = webhookHttpClient.deliver(new WebhookDeliveryRequest(
                attempt.destinationUrl(),
                attempt.payload(),
                attempt.receiverIdempotencyKey(),
                attempt.signingVersion()
            ));
        } catch (RuntimeException exception) {
            return observed(
                completeFailure(attempt, failureClassifier.classify(exception), null, safeMessage(exception)),
                attempt,
                startedNanos
            );
        }

        if (result.successful()) {
            if (!complete(attempt, "SUCCEEDED", "SUCCEEDED", result.httpStatus(), null, null)) {
                return observed(DeliveryProcessingResult.completed("LOST_LEASE"), attempt, startedNanos);
            }
            return observed(DeliveryProcessingResult.completed("SUCCEEDED"), attempt, startedNanos);
        }
        return observed(
            completeFailure(
                attempt,
                failureClassifier.classify(result),
                result.httpStatus(),
                "receiver returned HTTP " + result.httpStatus()
            ),
            attempt,
            startedNanos
        );
    }

    private DeliveryProcessingResult completeFailure(
        StartedDeliveryAttempt attempt,
        FailureDecision decision,
        Integer httpStatus,
        String errorMessage
    ) {
        Instant finishedAt = clock.instant();
        if (decision.retryable() && attempt.attemptNumber() < maxAttempts) {
            int updated = deliveryRepository.completeRetryableAttempt(
                attempt,
                httpStatus,
                decision.errorClass(),
                errorMessage,
                retryBackoff.nextAttemptAt(finishedAt, attempt.attemptNumber()),
                finishedAt
            );
            return updated == 0
                ? lostLease(attempt)
                : DeliveryProcessingResult.completed("RETRY_WAITING");
        }

        String deliveryStatus = decision.retryable() ? "DEAD_LETTERED" : "FAILED_PERMANENT";
        String attemptStatus = decision.retryable() ? "FAILED_RETRYABLE" : "FAILED_PERMANENT";
        String deadLetterReason = decision.retryable()
            ? "RETRY_EXHAUSTED_" + decision.reasonCode()
            : decision.reasonCode();
        int updated = deliveryRepository.completeTerminalAttempt(
            attempt,
            deliveryStatus,
            attemptStatus,
            httpStatus,
            decision.errorClass(),
            errorMessage,
            deadLetterReason,
            finishedAt
        );
        return updated == 0
            ? lostLease(attempt)
            : DeliveryProcessingResult.completed(deliveryStatus);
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

    private DeliveryProcessingResult lostLease(StartedDeliveryAttempt attempt) {
        log.warn("delivery lease was lost before attempt completion deliveryId={}", attempt.deliveryId());
        return DeliveryProcessingResult.completed("LOST_LEASE");
    }

    private DeliveryProcessingResult observed(
        DeliveryProcessingResult result,
        StartedDeliveryAttempt attempt,
        long startedNanos
    ) {
        if (operationalMetrics != null) {
            operationalMetrics.attemptCompleted(result.outcome(), System.nanoTime() - startedNanos);
            if ("RETRY_WAITING".equals(result.outcome()) || "DEAD_LETTERED".equals(result.outcome())) {
                operationalMetrics.retryDecision(result.outcome());
            }
        }
        log.atInfo()
            .addKeyValue("delivery_id", attempt.deliveryId())
            .addKeyValue("attempt_id", attempt.attemptId())
            .addKeyValue("attempt_number", attempt.attemptNumber())
            .addKeyValue("outcome", result.outcome())
            .log("delivery attempt completed");
        return result;
    }

    private static String safeMessage(RuntimeException exception) {
        String message = exception.getMessage();
        if (message == null || message.isBlank()) {
            return exception.getClass().getSimpleName();
        }
        return message.length() <= 200 ? message : message.substring(0, 200);
    }
}
