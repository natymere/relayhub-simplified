package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.mockreceiver.MockReceiverStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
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

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "relayhub.queue.enabled=true",
        "relayhub.mock-receiver.base-url=self",
        "relayhub.outbox.poll-interval-ms=25",
        "relayhub.kafka.poll-timeout-ms=25",
        "relayhub.retry.scheduler-interval-ms=25",
        "relayhub.delivery.reaper-interval-ms=25"
    }
)
class InvalidKafkaMessageIntegrationTest {
    private static final String GROUP = "relayhub-s4-invalid-" + UUID.randomUUID();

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
        registry.add("relayhub.kafka.consumer-group", () -> GROUP);
    }

    @LocalServerPort
    int port;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    MockReceiverStore receiverStore;

    /**
     * Verifies that a malformed record receives durable idempotent DLQ disposition and does not block the next valid record.
     * This matters because poison input must remain inspectable while allowing contiguous partition progress.
     */
    @Test
    void malformedRecordIsPersistedAndDoesNotBlockFollowingValidWork() throws Exception {
        kafkaTemplate.send(DeliveryRequestedMessage.TOPIC, "poison", "{not-json")
            .get(5, TimeUnit.SECONDS);

        RestClient client = RestClient.builder().baseUrl("http://localhost:" + port).build();
        createDestination(client, "s4.invalid.following");
        String deliveryId = submitEvent(client, "s4.invalid.following");

        JsonNode delivery = awaitDelivery(client, deliveryId, "SUCCEEDED", Duration.ofSeconds(20));
        assertThat(delivery.get("attempts")).hasSize(1);
        awaitCount("invalid_kafka_messages", 1);
        awaitCount("dead_letters", 1);

        assertThat(jdbc.queryForObject(
            "SELECT reason_code FROM invalid_kafka_messages",
            String.class
        )).isEqualTo("MALFORMED_JSON");
        String dlqPayload = awaitDlqPayload();
        assertThat(dlqPayload)
            .contains("MALFORMED_JSON")
            .doesNotContain("not-json")
            .doesNotContain("payload");
        assertThat(receiverStore.all()).hasSize(1);
    }

    private void createDestination(RestClient client, String eventType) {
        client.post()
            .uri("/destinations")
            .contentType(MediaType.APPLICATION_JSON)
            .body("""
                {
                  "name": "invalid-following",
                  "mockPath": "/mock/invalid-following",
                  "eventTypes": ["%s"]
                }
                """.formatted(eventType))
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
                  "payload": {"valid": true}
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), eventType))
            .retrieve()
            .requiredBody(String.class);
        return objectMapper.readTree(body).get("deliveries").get(0).get("deliveryId").asText();
    }

    private JsonNode awaitDelivery(RestClient client, String deliveryId, String status, Duration timeout)
        throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            JsonNode delivery = objectMapper.readTree(client.get()
                .uri("/deliveries/{id}", deliveryId)
                .retrieve()
                .requiredBody(String.class));
            if (status.equals(delivery.get("status").asText())) {
                return delivery;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("delivery did not reach " + status);
    }

    private void awaitCount(String table, int expected) throws Exception {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            Integer count = jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
            if (count != null && count >= expected) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError(table + " did not reach count " + expected);
    }

    private String awaitDlqPayload() {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
            ConsumerConfig.GROUP_ID_CONFIG, "relayhub-s4-dlq-observer-" + UUID.randomUUID(),
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
        ))) {
            consumer.subscribe(java.util.List.of(DeliveryDeadLetteredMessage.TOPIC));
            Instant deadline = Instant.now().plusSeconds(10);
            while (Instant.now().isBefore(deadline)) {
                for (var record : consumer.poll(Duration.ofMillis(100))) {
                    if (record.value().contains("MALFORMED_JSON")) {
                        return record.value();
                    }
                }
            }
        }
        throw new AssertionError("DLQ Kafka record was not observed");
    }
}
