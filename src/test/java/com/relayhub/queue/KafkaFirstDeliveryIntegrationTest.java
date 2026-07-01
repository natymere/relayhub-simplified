package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.mockreceiver.MockReceiverStore;
import com.relayhub.mockreceiver.ReceivedWebhook;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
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
        "relayhub.outbox.poll-interval-ms=100",
        "relayhub.outbox.publish-batch-size=5",
        "relayhub.kafka.poll-timeout-ms=100"
    }
)
class KafkaFirstDeliveryIntegrationTest {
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
        registry.add("relayhub.kafka.consumer-group", () -> "relayhub-s2-test-" + UUID.randomUUID());
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    MockReceiverStore mockReceiverStore;

    @BeforeEach
    void clearReceiver() {
        mockReceiverStore.clear();
    }

    /**
     * Verifies the complete accepted-event to outbox, Kafka, durable attempt, and single HTTP-call path.
     * This matters because the product slice is valid only when asynchronous transport produces observable delivery.
     */
    @Test
    void submittedEventIsPublishedConsumedAndDeliveredOnce() throws Exception {
        RestClient client = client();
        createDestination(client, "invoice.created");

        ResponseEntity<String> acceptedResponse = client.post()
            .uri("/events")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "tenantId": "%s",
                  "idempotencyKey": "%s",
                  "eventType": "invoice.created",
                  "payload": {"invoiceId": "inv-s2", "amount": 1200}
                }
                """.formatted(UUID.randomUUID(), "idem-" + UUID.randomUUID()))
            .retrieve()
            .toEntity(String.class);

        assertThat(acceptedResponse.getStatusCode().value()).isEqualTo(202);
        JsonNode accepted = objectMapper.readTree(acceptedResponse.getBody());
        String deliveryId = accepted.get("deliveries").get(0).get("deliveryId").asText();
        String receiverIdempotencyKey = "relayhub-delivery-" + deliveryId;

        JsonNode delivered = awaitDelivered(client, deliveryId);

        assertThat(delivered.get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(delivered.get("outboxStatus").asText()).isEqualTo("PUBLISHED");
        assertThat(delivered.get("attempts").size()).isEqualTo(1);
        JsonNode attempt = delivered.get("attempts").get(0);
        assertThat(attempt.get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(attempt.get("httpStatus").asInt()).isEqualTo(204);
        assertThat(attempt.get("startedAt").asText()).isNotBlank();
        assertThat(attempt.get("finishedAt").asText()).isNotBlank();

        List<ReceivedWebhook> received = mockReceiverStore.findByIdempotencyKey(receiverIdempotencyKey);
        assertThat(received).hasSize(1);
        ReceivedWebhook webhook = received.get(0);
        assertThat(webhook.path()).isEqualTo("/mock/s2-success");
        assertThat(webhook.body()).contains("\"invoiceId\": \"inv-s2\"");
        assertThat(webhook.signingVersion()).isEqualTo("v1");
        assertThat(webhook.deliveryStatusVisible()).isEqualTo("IN_PROGRESS");
        assertThat(webhook.runningAttemptsVisible()).isEqualTo(1);
    }

    private void createDestination(RestClient client, String eventType) {
        ResponseEntity<String> response = client.post()
            .uri("/destinations")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "name": "s2-success",
                  "mockPath": "/mock/s2-success",
                  "eventTypes": ["%s"],
                  "secretRef": "demo/s2-success",
                  "secretVersion": "v1",
                  "signingVersion": "v1"
                }
                """.formatted(eventType))
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(201);
    }

    private JsonNode awaitDelivered(RestClient client, String deliveryId) throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(20));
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

    private RestClient client() {
        return RestClient.builder()
            .baseUrl("http://localhost:" + port)
            .build();
    }
}
