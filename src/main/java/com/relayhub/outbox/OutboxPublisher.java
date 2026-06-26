package com.relayhub.outbox;

import com.relayhub.shared.NamedThreadFactory;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class OutboxPublisher implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Clock clock;
    private final String publisherId;
    private final int batchSize;
    private final Duration leaseTimeout;
    private final Duration sendTimeout;
    private final Duration retryDelay;
    private final Duration pollInterval;
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-outbox-publisher");
    private volatile Thread thread;

    public OutboxPublisher(
        OutboxRepository outboxRepository,
        KafkaTemplate<String, String> kafkaTemplate,
        Clock clock,
        @Value("${relayhub.outbox.poll-interval-ms}") long pollIntervalMs,
        @Value("${relayhub.outbox.publish-batch-size}") int batchSize,
        @Value("${relayhub.outbox.lease-timeout-ms}") long leaseTimeoutMs,
        @Value("${relayhub.outbox.send-timeout-ms}") long sendTimeoutMs,
        @Value("${relayhub.outbox.retry-delay-ms}") long retryDelayMs
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.clock = clock;
        this.publisherId = "outbox-" + UUID.randomUUID();
        this.batchSize = batchSize;
        this.leaseTimeout = Duration.ofMillis(leaseTimeoutMs);
        this.sendTimeout = Duration.ofMillis(sendTimeoutMs);
        this.retryDelay = Duration.ofMillis(retryDelayMs);
        this.pollInterval = Duration.ofMillis(pollIntervalMs);
    }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        thread = threadFactory.newThread(this::runLoop);
        thread.start();
    }

    @Override
    public synchronized void stop() {
        running.set(false);
        Thread activeThread = thread;
        if (activeThread != null) {
            activeThread.interrupt();
            try {
                activeThread.join(5_000);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    private void runLoop() {
        while (running.get()) {
            try {
                publishAvailable();
            } catch (Exception exception) {
                log.warn("outbox publisher loop failed", exception);
            }
            sleepUntilNextPoll();
        }
    }

    private void sleepUntilNextPoll() {
        try {
            Thread.sleep(pollInterval.toMillis());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    public void publishAvailable() {
        for (int index = 0; index < batchSize; index++) {
            Optional<OutboxMessage> claimed = claimNext();
            if (claimed.isEmpty()) {
                return;
            }
            publish(claimed.get());
        }
    }

    private Optional<OutboxMessage> claimNext() {
        Instant now = clock.instant();
        return outboxRepository.claimNextDue(
            publisherId,
            UUID.randomUUID(),
            now,
            now.plus(leaseTimeout)
        );
    }

    private void publish(OutboxMessage message) {
        try {
            kafkaTemplate.send(message.topic(), message.kafkaKey(), message.payload())
                .get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            int updated = outboxRepository.markPublished(message.outboxId(), message.lockToken(), clock.instant());
            if (updated == 0) {
                log.warn("outbox publish acknowledgement could not mark row published outboxId={}", message.outboxId());
            }
        } catch (Exception exception) {
            Instant now = clock.instant();
            outboxRepository.releaseAfterFailure(
                message.outboxId(),
                message.lockToken(),
                now.plus(retryDelay),
                now
            );
            log.warn(
                "outbox publish failed outboxId={} topic={} key={}",
                message.outboxId(),
                message.topic(),
                message.kafkaKey(),
                exception
            );
        }
    }
}
