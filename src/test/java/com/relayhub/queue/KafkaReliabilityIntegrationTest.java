package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.mockreceiver.MockReceiverStore;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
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

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "relayhub.queue.enabled=true",
        "relayhub.mock-receiver.base-url=self",
        "relayhub.mock-receiver.slow-response-ms=250",
        "relayhub.http.read-timeout-ms=50",
        "relayhub.outbox.poll-interval-ms=25",
        "relayhub.kafka.poll-timeout-ms=25",
        "relayhub.retry.base-delay-ms=100",
        "relayhub.retry.max-delay-ms=200",
        "relayhub.retry.scheduler-interval-ms=25",
        "relayhub.delivery.reaper-interval-ms=25"
    }
)
class KafkaReliabilityIntegrationTest {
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
        registry.add("relayhub.kafka.consumer-group", () -> "relayhub-s4-reliability-" + UUID.randomUUID());
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MockReceiverStore receiverStore;

    @BeforeEach
    void clearReceiver() {
        receiverStore.clear();
    }

    /**
     * Verifies that a transient receiver failure waits in durable retry state and later succeeds on a second attempt.
     * This matters because retry delay must survive independently of worker threads and process timing.
     */
    @Test
    void transientFailureWaitsDurablyAndThenSucceeds() throws Exception {
        RestClient client = client();
        String eventType = "s4.transient." + UUID.randomUUID();
        createDestination(client, eventType, "/mock/transient-once");
        String deliveryId = submitEvent(client, eventType);

        JsonNode delivery = awaitStatus(client, deliveryId, "SUCCEEDED", Duration.ofSeconds(20));

        assertThat(delivery.get("attemptCount").asInt()).isEqualTo(2);
        assertThat(delivery.get("nextAttemptAt").isNull()).isTrue();
        assertThat(delivery.get("attempts")).hasSize(2);
        assertThat(delivery.get("attempts").get(0).get("status").asText()).isEqualTo("FAILED_RETRYABLE");
        assertThat(delivery.get("attempts").get(1).get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(receiverStore.findByIdempotencyKey("relayhub-delivery-" + deliveryId)).hasSize(2);
    }

    /**
     * Verifies one-attempt permanent failure and bounded retry exhaustion, each with one dead-letter record.
     * This matters because terminal outcomes must stop processing and leave singular inspectable evidence.
     */
    @Test
    void permanentAndExhaustedFailuresCreateSingleDlqEvidence() throws Exception {
        RestClient client = client();
        String permanentType = "s4.permanent." + UUID.randomUUID();
        createDestination(client, permanentType, "/mock/status-400");
        String permanentId = submitEvent(client, permanentType);
        JsonNode permanent = awaitStatus(client, permanentId, "FAILED_PERMANENT", Duration.ofSeconds(20));

        String exhaustedType = "s4.exhausted." + UUID.randomUUID();
        createDestination(client, exhaustedType, "/mock/status-503");
        String exhaustedId = submitEvent(client, exhaustedType);
        JsonNode exhausted = awaitStatus(client, exhaustedId, "DEAD_LETTERED", Duration.ofSeconds(20));

        assertThat(permanent.get("attemptCount").asInt()).isEqualTo(1);
        assertThat(permanent.get("deadLetter").get("reasonCode").asText()).isEqualTo("HTTP_400");
        assertThat(exhausted.get("attemptCount").asInt()).isEqualTo(3);
        assertThat(exhausted.get("deadLetter").get("reasonCode").asText()).isEqualTo("RETRY_EXHAUSTED_HTTP_503");
        assertThat(deadLetterCount(permanentId)).isEqualTo(1);
        assertThat(deadLetterCount(exhaustedId)).isEqualTo(1);
    }

    /**
     * Verifies that timeouts remain retryable-but-ambiguous and every external call carries one stable receiver key.
     * This matters because RelayHub cannot prove whether a timed-out receiver acted and must control possible duplicates.
     */
    @Test
    void timeoutRemainsAmbiguousAndEveryAttemptUsesTheStableReceiverKey() throws Exception {
        RestClient client = client();
        String eventType = "s4.timeout." + UUID.randomUUID();
        createDestination(client, eventType, "/mock/slow-timeout");
        String deliveryId = submitEvent(client, eventType);
        JsonNode delivery = awaitStatus(client, deliveryId, "DEAD_LETTERED", Duration.ofSeconds(20));
        String receiverKey = "relayhub-delivery-" + deliveryId;
        awaitReceiverCount(receiverKey, 3);

        assertThat(delivery.get("attemptCount").asInt()).isEqualTo(3);
        assertThat(delivery.get("attempts")).hasSize(3);
        assertThat(delivery.get("attempts").get(0).get("errorClass").asText()).isEqualTo("HTTP_TIMEOUT");
        assertThat(receiverStore.findByIdempotencyKey(receiverKey))
            .allMatch(received -> receiverKey.equals(received.receiverIdempotencyKey()));
    }

    private RestClient client() {
        return RestClient.builder().baseUrl("http://localhost:" + port).build();
    }

    private void createDestination(RestClient client, String eventType, String mockPath) {
        client.post()
            .uri("/destinations")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "name": "%s",
                  "mockPath": "%s",
                  "eventTypes": ["%s"]
                }
                """.formatted(eventType, mockPath, eventType))
            .retrieve()
            .toBodilessEntity();
    }

    private String submitEvent(RestClient client, String eventType) throws Exception {
        String body = client.post()
            .uri("/events")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "tenantId": "%s",
                  "idempotencyKey": "%s",
                  "eventType": "%s",
                  "payload": {"milestone": "S4"}
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), eventType))
            .retrieve()
            .requiredBody(String.class);
        return objectMapper.readTree(body).get("deliveries").get(0).get("deliveryId").asText();
    }

    private JsonNode awaitStatus(RestClient client, String deliveryId, String expected, Duration timeout)
        throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        JsonNode last = null;
        while (Instant.now().isBefore(deadline)) {
            last = objectMapper.readTree(client.get()
                .uri("/deliveries/{id}", deliveryId)
                .retrieve()
                .requiredBody(String.class));
            if (expected.equals(last.get("status").asText())) {
                return last;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("delivery did not reach " + expected + "; last=" + last);
    }

    private int deadLetterCount(String deliveryId) {
        return jdbc.queryForObject(
            "SELECT count(*) FROM dead_letters WHERE delivery_id = ?",
            Integer.class,
            UUID.fromString(deliveryId)
        );
    }

    private void awaitReceiverCount(String receiverKey, int expected) throws Exception {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            if (receiverStore.findByIdempotencyKey(receiverKey).size() >= expected) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("receiver did not observe " + expected + " calls for " + receiverKey);
    }
}
