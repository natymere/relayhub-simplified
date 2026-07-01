package com.relayhub.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "relayhub")
public record RelayHubProperties(
    Http http,
    MockReceiver mockReceiver,
    Queue queue,
    Kafka kafka,
    Outbox outbox,
    Delivery delivery,
    Retry retry,
    Observability observability
) {
    public RelayHubProperties {
        require(http != null, "relayhub.http is required");
        require(mockReceiver != null, "relayhub.mock-receiver is required");
        require(queue != null, "relayhub.queue is required");
        require(kafka != null, "relayhub.kafka is required");
        require(outbox != null, "relayhub.outbox is required");
        require(delivery != null, "relayhub.delivery is required");
        require(retry != null, "relayhub.retry is required");
        require(observability != null, "relayhub.observability is required");

        require(
            delivery.leaseTimeoutMs() > http.connectTimeoutMs() + http.readTimeoutMs(),
            "relayhub.delivery.lease-timeout-ms must exceed relayhub.http.connect-timeout-ms "
                + "+ relayhub.http.read-timeout-ms"
        );
        require(
            outbox.leaseTimeoutMs() > outbox.sendTimeoutMs(),
            "relayhub.outbox.lease-timeout-ms must exceed relayhub.outbox.send-timeout-ms"
        );
        require(
            kafka.maxPollRecords() <= delivery.workerThreads() + delivery.queueCapacity(),
            "relayhub.kafka.max-poll-records must not exceed delivery worker threads + queue capacity"
        );
    }

    public record Http(long connectTimeoutMs, long readTimeoutMs) {
        public Http {
            positive(connectTimeoutMs, "relayhub.http.connect-timeout-ms");
            positive(readTimeoutMs, "relayhub.http.read-timeout-ms");
        }

        public Duration connectTimeout() {
            return Duration.ofMillis(connectTimeoutMs);
        }

        public Duration readTimeout() {
            return Duration.ofMillis(readTimeoutMs);
        }
    }

    public record MockReceiver(String baseUrl, long slowResponseMs) {
        public MockReceiver {
            require(baseUrl != null && !baseUrl.isBlank(), "relayhub.mock-receiver.base-url is required");
            nonNegative(slowResponseMs, "relayhub.mock-receiver.slow-response-ms");
        }

        public Duration slowResponse() {
            return Duration.ofMillis(slowResponseMs);
        }
    }

    public record Queue(boolean enabled) {
    }

    public record Kafka(
        String bootstrapServers,
        String consumerGroup,
        long pollTimeoutMs,
        int maxPollRecords,
        long adminTimeoutMs
    ) {
        public Kafka {
            require(
                bootstrapServers != null && !bootstrapServers.isBlank(),
                "relayhub.kafka.bootstrap-servers is required"
            );
            require(consumerGroup != null && !consumerGroup.isBlank(), "relayhub.kafka.consumer-group is required");
            positive(pollTimeoutMs, "relayhub.kafka.poll-timeout-ms");
            positive(maxPollRecords, "relayhub.kafka.max-poll-records");
            positive(adminTimeoutMs, "relayhub.kafka.admin-timeout-ms");
        }

        public Duration pollTimeout() {
            return Duration.ofMillis(pollTimeoutMs);
        }

        public Duration adminTimeout() {
            return Duration.ofMillis(adminTimeoutMs);
        }
    }

    public record Outbox(
        long pollIntervalMs,
        int publishBatchSize,
        long leaseTimeoutMs,
        long sendTimeoutMs,
        long retryDelayMs
    ) {
        public Outbox {
            positive(pollIntervalMs, "relayhub.outbox.poll-interval-ms");
            positive(publishBatchSize, "relayhub.outbox.publish-batch-size");
            positive(leaseTimeoutMs, "relayhub.outbox.lease-timeout-ms");
            positive(sendTimeoutMs, "relayhub.outbox.send-timeout-ms");
            positive(retryDelayMs, "relayhub.outbox.retry-delay-ms");
        }
    }

    public record Delivery(
        String workerId,
        long leaseTimeoutMs,
        int workerThreads,
        int queueCapacity,
        long shutdownTimeoutMs,
        long reaperIntervalMs,
        int reaperBatchSize
    ) {
        public Delivery {
            require(workerId != null && !workerId.isBlank(), "relayhub.delivery.worker-id is required");
            positive(leaseTimeoutMs, "relayhub.delivery.lease-timeout-ms");
            positive(workerThreads, "relayhub.delivery.worker-threads");
            positive(queueCapacity, "relayhub.delivery.queue-capacity");
            positive(shutdownTimeoutMs, "relayhub.delivery.shutdown-timeout-ms");
            positive(reaperIntervalMs, "relayhub.delivery.reaper-interval-ms");
            positive(reaperBatchSize, "relayhub.delivery.reaper-batch-size");
        }
    }

    public record Retry(
        int maxAttempts,
        long baseDelayMs,
        long maxDelayMs,
        long schedulerIntervalMs,
        int schedulerBatchSize
    ) {
        public Retry {
            positive(maxAttempts, "relayhub.retry.max-attempts");
            positive(baseDelayMs, "relayhub.retry.base-delay-ms");
            positive(maxDelayMs, "relayhub.retry.max-delay-ms");
            require(
                maxDelayMs >= baseDelayMs,
                "relayhub.retry.max-delay-ms must be at least relayhub.retry.base-delay-ms"
            );
            positive(schedulerIntervalMs, "relayhub.retry.scheduler-interval-ms");
            positive(schedulerBatchSize, "relayhub.retry.scheduler-batch-size");
        }
    }

    public record Observability(long refreshIntervalMs) {
        public Observability {
            positive(refreshIntervalMs, "relayhub.observability.refresh-interval-ms");
        }
    }

    private static void positive(long value, String property) {
        require(value > 0, property + " must be positive");
    }

    private static void nonNegative(long value, String property) {
        require(value >= 0, property + " must not be negative");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
