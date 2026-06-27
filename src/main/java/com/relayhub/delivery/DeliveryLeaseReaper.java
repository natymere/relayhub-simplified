package com.relayhub.delivery;

import com.relayhub.shared.NamedThreadFactory;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class DeliveryLeaseReaper implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(DeliveryLeaseReaper.class);

    private final DeliveryRepository deliveryRepository;
    private final Clock clock;
    private final int batchSize;
    private final int maxAttempts;
    private final Duration pollInterval;
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-lease-reaper");
    private volatile Thread thread;

    public DeliveryLeaseReaper(
        DeliveryRepository deliveryRepository,
        Clock clock,
        @Value("${relayhub.delivery.reaper-batch-size}") int batchSize,
        @Value("${relayhub.delivery.reaper-interval-ms}") long pollIntervalMs,
        @Value("${relayhub.retry.max-attempts}") int maxAttempts
    ) {
        this.deliveryRepository = deliveryRepository;
        this.clock = clock;
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.pollInterval = Duration.ofMillis(pollIntervalMs);
    }

    public int runOnce() {
        return deliveryRepository.recoverExpired(clock.instant(), batchSize, maxAttempts);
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
                runOnce();
            } catch (RuntimeException exception) {
                log.warn("delivery lease recovery scan failed", exception);
            }
            try {
                Thread.sleep(pollInterval.toMillis());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
