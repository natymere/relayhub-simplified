package com.relayhub.retry;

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
public class RetryScheduler implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    private final RetryRepository retryRepository;
    private final Clock clock;
    private final int batchSize;
    private final Duration pollInterval;
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-retry-scheduler");
    private volatile Thread thread;

    public RetryScheduler(
        RetryRepository retryRepository,
        Clock clock,
        @Value("${relayhub.retry.scheduler-batch-size}") int batchSize,
        @Value("${relayhub.retry.scheduler-interval-ms}") long pollIntervalMs
    ) {
        this.retryRepository = retryRepository;
        this.clock = clock;
        this.batchSize = batchSize;
        this.pollInterval = Duration.ofMillis(pollIntervalMs);
    }

    public int runOnce() {
        return retryRepository.enqueueDue(clock.instant(), batchSize);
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
                log.warn("retry scheduler scan failed", exception);
            }
            try {
                Thread.sleep(pollInterval.toMillis());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
