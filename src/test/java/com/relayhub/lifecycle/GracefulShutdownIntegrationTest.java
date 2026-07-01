package com.relayhub.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import com.relayhub.config.RelayHubProperties;
import com.relayhub.delivery.DeliveryRepository;
import com.relayhub.delivery.DeliveryWorkerExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class GracefulShutdownIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    DeliveryRepository deliveryRepository;

    @Autowired
    JdbcTemplate jdbc;

    /**
     * Verifies that shutdown rejects new handoffs but lets an active task finish inside the configured bound.
     * This matters because graceful shutdown must stop intake without discarding work that can complete safely.
     */
    @Test
    void shutdownRejectsNewHandoffsAndDrainsAnActiveWorkerWithinTheBound() throws Exception {
        DeliveryWorkerExecutor executor = new DeliveryWorkerExecutor(new SimpleMeterRegistry(), properties(1_000));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        assertThat(executor.tryReserve()).isTrue();
        assertThat(executor.executeReserved(() -> {
            started.countDown();
            await(release);
        })).isTrue();
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> stopping = CompletableFuture.runAsync(executor::stop);
        Thread.sleep(50);
        assertThat(stopping).isNotDone();
        release.countDown();
        stopping.get(2, TimeUnit.SECONDS);

        assertThat(executor.isRunning()).isFalse();
        assertThat(executor.availableCapacity()).isEqualTo(executor.totalCapacity());
        assertThat(executor.tryReserve()).isFalse();
    }

    /**
     * Verifies that the executor interrupts work after its drain deadline instead of waiting indefinitely.
     * This matters because one slow receiver must not prevent a process from terminating within an operational bound.
     */
    @Test
    void shutdownTimeoutInterruptsLocalExecutionInsteadOfWaitingForever() throws Exception {
        DeliveryWorkerExecutor executor = new DeliveryWorkerExecutor(new SimpleMeterRegistry(), properties(25));
        CountDownLatch interrupted = new CountDownLatch(1);
        assertThat(executor.tryReserve()).isTrue();
        executor.executeReserved(() -> {
            try {
                Thread.sleep(Duration.ofSeconds(30));
            } catch (InterruptedException exception) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
        });

        long started = System.nanoTime();
        executor.stop();

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
        assertThat(interrupted.await(1, TimeUnit.SECONDS)).isTrue();
    }

    /**
     * Verifies that forced shutdown leaves an already claimed attempt durable until lease recovery abandons and requeues it.
     * This matters because interruption cannot atomically undo a possible external HTTP effect; recovery must preserve
     * evidence, retain the receiver idempotency key, and fence the stopped worker rather than silently losing the delivery.
     */
    @Test
    void shutdownTimeoutLeavesClaimedAttemptForDurableLeaseRecovery() throws Exception {
        UUID deliveryId = insertPendingDelivery();
        String receiverKey = jdbc.queryForObject(
            "SELECT receiver_idempotency_key FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        );
        DeliveryWorkerExecutor executor = new DeliveryWorkerExecutor(new SimpleMeterRegistry(), properties(25));
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        Instant startedAt = Instant.now();
        Instant leaseExpiresAt = startedAt.plusMillis(100);

        assertThat(executor.tryReserve()).isTrue();
        assertThat(executor.executeReserved(() -> {
            deliveryRepository.startAttempt(
                deliveryId,
                "shutdown-worker",
                UUID.randomUUID(),
                leaseExpiresAt,
                startedAt
            ).orElseThrow();
            claimed.countDown();
            try {
                Thread.sleep(Duration.ofSeconds(30));
            } catch (InterruptedException exception) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
        })).isTrue();
        assertThat(claimed.await(1, TimeUnit.SECONDS)).isTrue();

        executor.stop();

        assertThat(interrupted.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(deliveryStatus(deliveryId)).isEqualTo("IN_PROGRESS");
        assertThat(attemptStatus(deliveryId)).isEqualTo("RUNNING");
        long remainingLeaseMillis = Duration.between(Instant.now(), leaseExpiresAt).toMillis();
        if (remainingLeaseMillis > 0) {
            Thread.sleep(remainingLeaseMillis + 25);
        }

        assertThat(deliveryRepository.recoverExpired(Instant.now(), 10, 3)).isEqualTo(1);
        assertThat(deliveryStatus(deliveryId)).isEqualTo("PENDING");
        assertThat(attemptStatus(deliveryId)).isEqualTo("ABANDONED");
        assertThat(jdbc.queryForObject(
            "SELECT receiver_idempotency_key FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo(receiverKey);
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM outbox_messages WHERE logical_dedupe_key = ?",
            Integer.class,
            "delivery-requested:" + deliveryId + ":attempt:2"
        )).isEqualTo(1);
    }

    private static RelayHubProperties properties(long shutdownTimeoutMs) {
        return new RelayHubProperties(
            new RelayHubProperties.Http(100, 100),
            new RelayHubProperties.MockReceiver("http://localhost:8080", 0),
            new RelayHubProperties.Queue(true),
            new RelayHubProperties.Kafka("localhost:9092", "group", 100, 1, 100),
            new RelayHubProperties.Outbox(100, 1, 1_000, 500, 100),
            new RelayHubProperties.Delivery("worker", 1_000, 1, 1, shutdownTimeoutMs, 100, 1),
            new RelayHubProperties.Retry(3, 100, 1_000, 100, 1),
            new RelayHubProperties.Observability(100)
        );
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private UUID insertPendingDelivery() {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, 'shutdown', '/mock/shutdown', 'http://localhost:18080/mock/shutdown',
                        '["shutdown.test"]'::jsonb, 'v1')
                """, destinationId);
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id, tenant_id, idempotency_key, request_hash, event_type, payload
                )
                VALUES (?, ?, ?, ?, 'shutdown.test', '{"shutdown":true}'::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId
        );
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id, event_id, destination_id, destination_url, signing_version,
                    payload, payload_hash, receiver_idempotency_key
                )
                VALUES (?, ?, ?, 'http://localhost:18080/mock/shutdown', 'v1',
                        '{"shutdown":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            "hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );
        return deliveryId;
    }

    private String deliveryStatus(UUID deliveryId) {
        return jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        );
    }

    private String attemptStatus(UUID deliveryId) {
        return jdbc.queryForObject(
            "SELECT status FROM delivery_attempts WHERE delivery_id = ?",
            String.class,
            deliveryId
        );
    }
}
