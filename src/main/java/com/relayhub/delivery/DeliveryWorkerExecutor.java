package com.relayhub.delivery;

import com.relayhub.shared.NamedThreadFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class DeliveryWorkerExecutor {
    private final int workerThreads;
    private final int queueCapacity;
    private final Duration shutdownTimeout;
    private final ThreadPoolExecutor executor;
    private final Semaphore capacity;
    private final Counter rejectedHandoffs;

    public DeliveryWorkerExecutor(
        MeterRegistry meterRegistry,
        @Value("${relayhub.delivery.worker-threads}") int workerThreads,
        @Value("${relayhub.delivery.queue-capacity}") int queueCapacity,
        @Value("${relayhub.delivery.shutdown-timeout-ms}") long shutdownTimeoutMs
    ) {
        if (workerThreads < 1) {
            throw new IllegalArgumentException("relayhub.delivery.worker-threads must be at least 1");
        }
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("relayhub.delivery.queue-capacity must be at least 1");
        }
        this.workerThreads = workerThreads;
        this.queueCapacity = queueCapacity;
        this.shutdownTimeout = Duration.ofMillis(shutdownTimeoutMs);
        this.executor = new ThreadPoolExecutor(
            workerThreads,
            workerThreads,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            new NamedThreadFactory("relayhub-delivery-worker"),
            new ThreadPoolExecutor.AbortPolicy()
        );
        this.capacity = new Semaphore(workerThreads + queueCapacity);
        this.rejectedHandoffs = Counter.builder("relayhub.delivery.handoff.rejections")
            .description("Kafka records that could not reserve local delivery execution capacity")
            .register(meterRegistry);

        Gauge.builder("relayhub.delivery.worker.threads", this, DeliveryWorkerExecutor::workerThreads)
            .description("Configured delivery worker thread count")
            .register(meterRegistry);
        Gauge.builder("relayhub.delivery.queue.depth", this, DeliveryWorkerExecutor::queueDepth)
            .description("Delivery executor handoff queue depth")
            .register(meterRegistry);
        Gauge.builder("relayhub.delivery.inflight", this, DeliveryWorkerExecutor::inFlightDeliveries)
            .description("Delivery worker tasks currently running")
            .register(meterRegistry);
    }

    public boolean tryReserve() {
        if (!capacity.tryAcquire()) {
            rejectedHandoffs.increment();
            return false;
        }
        return true;
    }

    public boolean executeReserved(Runnable task) {
        try {
            executor.execute(() -> {
                try {
                    task.run();
                } finally {
                    capacity.release();
                }
            });
            return true;
        } catch (RejectedExecutionException exception) {
            capacity.release();
            rejectedHandoffs.increment();
            return false;
        }
    }

    public int totalCapacity() {
        return workerThreads + queueCapacity;
    }

    public int availableCapacity() {
        return capacity.availablePermits();
    }

    public int workerThreads() {
        return workerThreads;
    }

    public int queueDepth() {
        return executor.getQueue().size();
    }

    public int inFlightDeliveries() {
        return executor.getActiveCount();
    }

    public int queueCapacity() {
        return queueCapacity;
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(shutdownTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
