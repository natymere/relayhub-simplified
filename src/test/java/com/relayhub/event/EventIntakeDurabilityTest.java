package com.relayhub.event;

import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.relayhub.RelayHubApplication;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
class EventIntakeDurabilityTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Verifies that accepted event, snapshot, delivery, and outbox state survive application-context restart.
     * This matters because a successful API response must represent durable work, not process-local memory.
     */
    @Test
    void acceptedWorkSurvivesApplicationContextRestart() throws Exception {
        String eventId;
        String deliveryId;

        try (ConfigurableApplicationContext context = applicationContext()) {
            MockMvc mvc = mockMvc(context);
            mvc.perform(post("/destinations")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("""
                        {
                          "name": "durable-destination",
                          "mockPath": "/mock/durable",
                          "eventTypes": ["invoice.paid"],
                          "secretRef": "demo/durable",
                          "secretVersion": "v1",
                          "signingVersion": "v1"
                        }
                        """))
                .andExpect(status().isCreated());

            JsonNode accepted = objectMapper.readTree(mvc.perform(post("/events")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("""
                        {
                          "tenantId": "%s",
                          "idempotencyKey": "%s",
                          "eventType": "invoice.paid",
                          "payload": {"invoiceId": "inv-durable", "amount": 42}
                        }
                        """.formatted(UUID.randomUUID(), "idem-" + UUID.randomUUID())))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.deliveries", hasSize(1)))
                .andReturn()
                .getResponse()
                .getContentAsString());

            eventId = accepted.get("eventId").asText();
            deliveryId = accepted.get("deliveries").get(0).get("deliveryId").asText();
        }

        try (ConfigurableApplicationContext context = applicationContext()) {
            MockMvc mvc = mockMvc(context);
            mvc.perform(get("/events/{eventId}", eventId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value(eventId))
                .andExpect(jsonPath("$.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.deliveries[0].deliveryId").value(deliveryId))
                .andExpect(jsonPath("$.deliveries[0].status").value("PENDING"))
                .andExpect(jsonPath("$.deliveries[0].outboxStatus").value("PENDING"));

            mvc.perform(get("/deliveries/{deliveryId}", deliveryId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deliveryId").value(deliveryId))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.destinationUrl").value("http://localhost:18080/mock/durable"))
                .andExpect(jsonPath("$.payloadHash").isString())
                .andExpect(jsonPath("$.receiverIdempotencyKey").value("relayhub-delivery-" + deliveryId));
        }
    }

    private ConfigurableApplicationContext applicationContext() {
        return new SpringApplicationBuilder(RelayHubApplication.class)
            .web(WebApplicationType.SERVLET)
            .initializers(context -> TestPropertyValues.of(
                "server.port=0",
                "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "spring.datasource.username=" + POSTGRES.getUsername(),
                "spring.datasource.password=" + POSTGRES.getPassword(),
                "relayhub.mock-receiver.base-url=http://localhost:18080"
            ).applyTo(context))
            .run();
    }

    private static MockMvc mockMvc(ConfigurableApplicationContext context) {
        return MockMvcBuilders.webAppContextSetup((WebApplicationContext) context).build();
    }
}
