package com.relayhub.observability;

import com.relayhub.config.LifecyclePhases;
import com.relayhub.config.RelayHubProperties;
import com.relayhub.shared.NamedThreadFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class OperationalMetrics implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(OperationalMetrics.class);

    private final OperationalMetricsRepository repository;
    private final Clock clock;
    private final Duration refreshInterval;
    private final MeterRegistry meterRegistry;
    private final Counter acceptedEvents;
    private final Map<String, Timer> attemptTimers = new ConcurrentHashMap<>();
    private final Map<String, Counter> retryCounters = new ConcurrentHashMap<>();
    private final AtomicLong pendingDeliveries = new AtomicLong();
    private final AtomicLong oldestPendingAgeSeconds = new AtomicLong();
    private final AtomicLong retryBacklog = new AtomicLong();
    private final AtomicLong outboxBacklog = new AtomicLong();
    private final AtomicLong deadLetterCount = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-observability");
    private volatile Thread thread;

    public OperationalMetrics(
        OperationalMetricsRepository repository,
        Clock clock,
        MeterRegistry meterRegistry,
        RelayHubProperties properties
    ) {
        this.repository = repository;
        this.clock = clock;
        this.meterRegistry = meterRegistry;
        this.refreshInterval = Duration.ofMillis(properties.observability().refreshIntervalMs());
        this.acceptedEvents = Counter.builder("relayhub.events.accepted")
            .description("New inbound events durably accepted by this process")
            .register(meterRegistry);
        registerGauge("relayhub.delivery.pending", "Pending deliveries in PostgreSQL", pendingDeliveries);
        registerGauge(
            "relayhub.delivery.pending.oldest.age.seconds",
            "Age in seconds of the oldest pending delivery",
            oldestPendingAgeSeconds
        );
        registerGauge("relayhub.delivery.retry.backlog", "Deliveries waiting for retry", retryBacklog);
        registerGauge("relayhub.outbox.backlog", "Pending database-to-Kafka outbox messages", outboxBacklog);
        registerGauge("relayhub.deadletters.count", "Persisted dead-letter records", deadLetterCount);
    }

    public void eventAccepted() {
        acceptedEvents.increment();
    }

    public void attemptCompleted(String outcome, long elapsedNanos) {
        String normalized = normalizedOutcome(outcome);
        attemptTimers.computeIfAbsent(normalized, key -> Timer.builder("relayhub.delivery.attempt.duration")
                .description("Completed platform delivery attempt duration")
                .tag("outcome", key)
                .publishPercentileHistogram()
                .register(meterRegistry))
            .record(elapsedNanos, TimeUnit.NANOSECONDS);
    }

    public void retryDecision(String outcome) {
        String normalized = normalizedOutcome(outcome);
        retryCounters.computeIfAbsent(normalized, key -> Counter.builder("relayhub.delivery.retry.decisions")
                .description("Retry scheduling decisions made by this process")
                .tag("outcome", key)
                .register(meterRegistry))
            .increment();
    }

    public void refresh() {
        OperationalSnapshot snapshot = repository.snapshot(clock.instant());
        pendingDeliveries.set(snapshot.pendingDeliveries());
        oldestPendingAgeSeconds.set(snapshot.oldestPendingAgeSeconds());
        retryBacklog.set(snapshot.retryBacklog());
        outboxBacklog.set(snapshot.outboxBacklog());
        deadLetterCount.set(snapshot.deadLetterCount());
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
        Thread active = thread;
        if (active != null) {
            active.interrupt();
            try {
                active.join(5_000);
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

    @Override
    public int getPhase() {
        return LifecyclePhases.BACKGROUND_MAINTENANCE;
    }

    private void runLoop() {
        while (running.get()) {
            try {
                refresh();
            } catch (RuntimeException exception) {
                log.warn("operational metric refresh failed", exception);
            }
            try {
                Thread.sleep(refreshInterval.toMillis());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void registerGauge(String name, String description, AtomicLong value) {
        Gauge.builder(name, value, AtomicLong::get)
            .description(description)
            .register(meterRegistry);
    }

    private static String normalizedOutcome(String outcome) {
        String normalized = outcome == null ? "unknown" : outcome.toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "succeeded" -> "succeeded";
            case "retry_waiting", "failed_retryable" -> "retryable";
            case "failed_permanent" -> "permanent";
            case "dead_lettered" -> "exhausted";
            case "lost_lease" -> "lost_lease";
            default -> "other";
        };
    }
}
