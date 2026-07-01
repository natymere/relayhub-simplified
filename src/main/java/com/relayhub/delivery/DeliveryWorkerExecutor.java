package com.relayhub.delivery;

import com.relayhub.config.LifecyclePhases;
import com.relayhub.config.RelayHubProperties;
import com.relayhub.shared.NamedThreadFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class DeliveryWorkerExecutor implements SmartLifecycle {
    private final int workerThreads;
    private final int queueCapacity;
    private final Duration shutdownTimeout;
    private final ThreadPoolExecutor executor;
    private final Semaphore capacity;
    private final Counter rejectedHandoffs;
    private volatile boolean running = true;

    public DeliveryWorkerExecutor(
        MeterRegistry meterRegistry,
        RelayHubProperties properties
    ) {
        int workerThreads = properties.delivery().workerThreads();
        int queueCapacity = properties.delivery().queueCapacity();
        this.workerThreads = workerThreads;
        this.queueCapacity = queueCapacity;
        this.shutdownTimeout = Duration.ofMillis(properties.delivery().shutdownTimeoutMs());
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
        Gauge.builder("relayhub.delivery.worker.saturation", this, DeliveryWorkerExecutor::saturation)
            .description("Fraction of delivery execution capacity currently reserved")
            .register(meterRegistry);
    }

    public boolean tryReserve() {
        if (!running) {
            rejectedHandoffs.increment();
            return false;
        }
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

    public double saturation() {
        return 1.0 - ((double) availableCapacity() / totalCapacity());
    }

    @Override
    public void start() {
        running = true;
    }

    @Override
    public void stop() {
        running = false;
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

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return LifecyclePhases.DELIVERY_EXECUTOR;
    }
}
