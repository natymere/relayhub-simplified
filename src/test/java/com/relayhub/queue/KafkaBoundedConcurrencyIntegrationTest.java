package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.mockreceiver.MockReceiverStore;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "relayhub.queue.enabled=true",
        "relayhub.mock-receiver.base-url=self",
        "relayhub.mock-receiver.slow-response-ms=1200",
        "relayhub.outbox.poll-interval-ms=25",
        "relayhub.outbox.publish-batch-size=20",
        "relayhub.kafka.poll-timeout-ms=50",
        "relayhub.kafka.max-poll-records=3",
        "relayhub.delivery.worker-threads=2",
        "relayhub.delivery.queue-capacity=1"
    }
)
class KafkaBoundedConcurrencyIntegrationTest {
    private static final String CONSUMER_GROUP = "relayhub-s3-test-" + UUID.randomUUID();

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("relayhub.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("relayhub.kafka.consumer-group", () -> CONSUMER_GROUP);
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    MockReceiverStore mockReceiverStore;

    @Autowired
    MeterRegistry meterRegistry;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void clearReceiver() {
        mockReceiverStore.clear();
    }

    /**
     * Verifies fixed worker concurrency, bounded queueing, Kafka pause/resume, and eventual delivery under saturation.
     * This matters because backpressure must cap memory without losing accepted work or hiding overload.
     */
    @Test
    void boundedWorkerPoolPausesKafkaAndStillDeliversAllWork() throws Exception {
        RestClient client = client();
        createDestination(client);

        List<SubmittedDelivery> deliveries = new ArrayList<>();
        for (int index = 0; index < 8; index++) {
            deliveries.add(submitEvent(client, index));
        }

        SaturationSnapshot saturation = awaitSaturation();

        for (SubmittedDelivery delivery : deliveries) {
            JsonNode delivered = awaitDelivered(client, delivery.deliveryId());
            assertThat(delivered.get("status").asText()).isEqualTo("SUCCEEDED");
            assertThat(delivered.get("attempts").size()).isEqualTo(1);
        }

        assertThat(mockReceiverStore.maxConcurrentRequests()).isEqualTo(2);
        assertThat(saturation.maxInFlight()).isGreaterThanOrEqualTo(2);
        assertThat(saturation.maxQueueDepth()).isGreaterThanOrEqualTo(1);
        assertThat(saturation.maxPausedPartitions()).isGreaterThanOrEqualTo(1);
        assertThat(gaugeValue("relayhub.delivery.worker.threads")).isEqualTo(2.0);
        assertThat(meterRegistry.find("relayhub.delivery.handoff.rejections").counter()).isNotNull();
        assertMetricEndpointAvailable(client, "relayhub.delivery.worker.threads");
        assertMetricEndpointAvailable(client, "relayhub.delivery.queue.depth");
        assertMetricEndpointAvailable(client, "relayhub.delivery.inflight");
        assertMetricEndpointAvailable(client, "relayhub.delivery.handoff.rejections");
        assertMetricEndpointAvailable(client, "relayhub.kafka.paused.partitions");

        SubmittedDelivery first = deliveries.get(0);
        int receivedBeforeDuplicate = mockReceiverStore.findByIdempotencyKey(first.receiverIdempotencyKey()).size();
        long lastDuplicateOffset = -1;
        for (int index = 0; index < 50; index++) {
            lastDuplicateOffset = sendRequestedMessage(first);
        }
        awaitCommittedOffsetAtLeast(lastDuplicateOffset + 1);
        assertNoAdditionalAttempt(client, first.deliveryId(), first.receiverIdempotencyKey(), receivedBeforeDuplicate);
    }

    /**
     * Verifies that a fast later offset remains uncommitted while an earlier offset is still running.
     * This matters because concurrent completion order must not violate Kafka's contiguous partition commit boundary.
     */
    @Test
    void laterFinishedOffsetDoesNotCommitPastEarlierRunningOffset() throws Exception {
        RestClient client = client();
        SubmittedDelivery slow = insertPendingDelivery("ordering-slow", "/mock/ordering-slow");
        SubmittedDelivery fast = insertPendingDelivery("ordering-fast", "/mock/ordering-fast");

        long slowOffset = sendRequestedMessage(slow);
        long fastOffset = sendRequestedMessage(fast);

        assertThat(fastOffset).isEqualTo(slowOffset + 1);
        awaitDeliveryStates(client, slow.deliveryId(), "IN_PROGRESS", fast.deliveryId(), "SUCCEEDED");
        assertThat(committedOffset()).isLessThanOrEqualTo(slowOffset);

        awaitDelivered(client, slow.deliveryId());
        awaitCommittedOffsetAtLeast(fastOffset + 1);
    }

    private void createDestination(RestClient client) {
        ResponseEntity<String> response = client.post()
            .uri("/destinations")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "name": "s3-slow",
                  "mockPath": "/mock/s3-slow",
                  "eventTypes": ["invoice.s3.slow"],
                  "secretRef": "demo/s3-slow",
                  "secretVersion": "v1",
                  "signingVersion": "v1"
                }
                """)
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(201);
    }

    private SubmittedDelivery submitEvent(RestClient client, int index) throws Exception {
        ResponseEntity<String> response = client.post()
            .uri("/events")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "tenantId": "%s",
                  "idempotencyKey": "%s",
                  "eventType": "invoice.s3.slow",
                  "payload": {"invoiceId": "inv-s3-%d", "amount": %d}
                }
                """.formatted(UUID.randomUUID(), "idem-" + UUID.randomUUID(), index, 1000 + index))
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(202);
        JsonNode accepted = objectMapper.readTree(response.getBody());
        String eventId = accepted.get("eventId").asText();
        JsonNode delivery = accepted.get("deliveries").get(0);
        String deliveryId = delivery.get("deliveryId").asText();
        String destinationId = delivery.get("destinationId").asText();
        return new SubmittedDelivery(
            eventId,
            destinationId,
            deliveryId,
            "relayhub-delivery-" + deliveryId
        );
    }

    private SaturationSnapshot awaitSaturation() throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(20));
        SaturationSnapshot snapshot = new SaturationSnapshot(0, 0, 0);
        while (Instant.now().isBefore(deadline)) {
            snapshot = snapshot.merge(new SaturationSnapshot(
                gaugeValue("relayhub.delivery.inflight"),
                gaugeValue("relayhub.delivery.queue.depth"),
                gaugeValue("relayhub.kafka.paused.partitions")
            ));
            if (
                snapshot.maxInFlight() >= 2
                    && snapshot.maxQueueDepth() >= 1
                    && snapshot.maxPausedPartitions() >= 1
            ) {
                return snapshot;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("worker saturation was not observed; last snapshot=" + snapshot);
    }

    private JsonNode awaitDelivered(RestClient client, String deliveryId) throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
        AssertionError lastAssertion = null;
        while (Instant.now().isBefore(deadline)) {
            JsonNode delivery = objectMapper.readTree(client.get()
                .uri("/deliveries/{deliveryId}", deliveryId)
                .retrieve()
                .requiredBody(String.class));
            try {
                assertThat(delivery.get("status").asText()).isEqualTo("SUCCEEDED");
                assertThat(delivery.get("attempts").size()).isEqualTo(1);
                return delivery;
            } catch (AssertionError assertion) {
                lastAssertion = assertion;
                Thread.sleep(100);
            }
        }
        if (lastAssertion != null) {
            throw lastAssertion;
        }
        throw new AssertionError("delivery did not complete before timeout");
    }

    private long sendRequestedMessage(SubmittedDelivery delivery) throws Exception {
        ObjectNode payload = objectMapper.createObjectNode();
        payload.put("messageVersion", 1);
        payload.put("eventId", delivery.eventId());
        payload.put("destinationId", delivery.destinationId());
        payload.put("deliveryId", delivery.deliveryId());
        payload.put("createdAt", Instant.now().toString());
        return kafkaTemplate.send(
                DeliveryRequestedMessage.TOPIC,
                delivery.deliveryId(),
                objectMapper.writeValueAsString(payload)
            )
            .get(5, TimeUnit.SECONDS)
            .getRecordMetadata()
            .offset();
    }

    private void awaitDeliveryStates(
        RestClient client,
        String firstDeliveryId,
        String firstStatus,
        String secondDeliveryId,
        String secondStatus
    ) throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(10));
        while (Instant.now().isBefore(deadline)) {
            JsonNode first = delivery(client, firstDeliveryId);
            JsonNode second = delivery(client, secondDeliveryId);
            if (
                firstStatus.equals(first.get("status").asText())
                    && secondStatus.equals(second.get("status").asText())
            ) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(
            "delivery states did not become " + firstStatus + " and " + secondStatus + " before timeout"
        );
    }

    private JsonNode delivery(RestClient client, String deliveryId) throws Exception {
        return objectMapper.readTree(client.get()
            .uri("/deliveries/{deliveryId}", deliveryId)
            .retrieve()
            .requiredBody(String.class));
    }

    private long committedOffset() throws Exception {
        TopicPartition partition = new TopicPartition(DeliveryRequestedMessage.TOPIC, 0);
        try (AdminClient adminClient = AdminClient.create(Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        ))) {
            Map<TopicPartition, OffsetAndMetadata> offsets = adminClient.listConsumerGroupOffsets(CONSUMER_GROUP)
                .partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS);
            OffsetAndMetadata committed = offsets.get(partition);
            return committed == null ? -1 : committed.offset();
        }
    }

    private void awaitCommittedOffsetAtLeast(long expectedOffset) throws Exception {
        TopicPartition partition = new TopicPartition(DeliveryRequestedMessage.TOPIC, 0);
        Instant deadline = Instant.now().plus(Duration.ofSeconds(10));
        try (AdminClient adminClient = AdminClient.create(Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            KAFKA.getBootstrapServers()
        ))) {
            while (Instant.now().isBefore(deadline)) {
                Map<TopicPartition, OffsetAndMetadata> offsets = adminClient.listConsumerGroupOffsets(CONSUMER_GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
                OffsetAndMetadata committed = offsets.get(partition);
                if (committed != null && committed.offset() >= expectedOffset) {
                    return;
                }
                Thread.sleep(100);
            }
        }
        throw new AssertionError("consumer group did not commit duplicate record offset " + expectedOffset);
    }

    private void assertNoAdditionalAttempt(
        RestClient client,
        String deliveryId,
        String receiverIdempotencyKey,
        int receivedBeforeDuplicate
    ) throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(2));
        while (Instant.now().isBefore(deadline)) {
            JsonNode delivery = objectMapper.readTree(client.get()
                .uri("/deliveries/{deliveryId}", deliveryId)
                .retrieve()
                .requiredBody(String.class));
            assertThat(delivery.get("attempts").size()).isEqualTo(1);
            assertThat(mockReceiverStore.findByIdempotencyKey(receiverIdempotencyKey)).hasSize(receivedBeforeDuplicate);
            Thread.sleep(100);
        }
    }

    private double gaugeValue(String name) {
        Gauge gauge = meterRegistry.find(name).gauge();
        assertThat(gauge).as(name).isNotNull();
        return gauge.value();
    }

    private void assertMetricEndpointAvailable(RestClient client, String meterName) {
        ResponseEntity<String> response = client.get()
            .uri("/actuator/metrics/{meterName}", meterName)
            .retrieve()
            .toEntity(String.class);
        assertThat(response.getStatusCode().value()).isEqualTo(200);
    }

    private SubmittedDelivery insertPendingDelivery(String suffix, String mockPath) {
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id,
                    name,
                    mock_path,
                    url,
                    event_types,
                    signing_version
                )
                VALUES (?, ?, ?, ?, '["invoice.s3.ordering"]'::jsonb, 'v1')
                """,
            destinationId,
            "destination-" + suffix,
            mockPath,
            "http://localhost:" + port + mockPath
        );
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    event_type,
                    payload
                )
                VALUES (?, ?, ?, ?, 'invoice.s3.ordering', '{"ordering":true}'::jsonb)
                """,
            eventId,
            UUID.randomUUID(),
            "idem-" + eventId,
            "hash-" + eventId
        );
        jdbc.update("""
                INSERT INTO deliveries (
                    delivery_id,
                    event_id,
                    destination_id,
                    destination_url,
                    signing_version,
                    payload,
                    payload_hash,
                    receiver_idempotency_key
                )
                VALUES (?, ?, ?, ?, 'v1', '{"ordering":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            "http://localhost:" + port + mockPath,
            "payload-hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );
        return new SubmittedDelivery(
            eventId.toString(),
            destinationId.toString(),
            deliveryId.toString(),
            "relayhub-delivery-" + deliveryId
        );
    }

    private RestClient client() {
        return RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .build();
    }

    private record SubmittedDelivery(
        String eventId,
        String destinationId,
        String deliveryId,
        String receiverIdempotencyKey
    ) {
    }

    private record SaturationSnapshot(
        double maxInFlight,
        double maxQueueDepth,
        double maxPausedPartitions
    ) {
        SaturationSnapshot merge(SaturationSnapshot other) {
            return new SaturationSnapshot(
                Math.max(maxInFlight, other.maxInFlight),
                Math.max(maxQueueDepth, other.maxQueueDepth),
                Math.max(maxPausedPartitions, other.maxPausedPartitions)
            );
        }
    }
}
