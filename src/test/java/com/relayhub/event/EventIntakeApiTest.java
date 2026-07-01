package com.relayhub.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.relayhub.PostgresSpringBootTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@AutoConfigureMockMvc
class EventIntakeApiTest extends PostgresSpringBootTest {
    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper objectMapper;

    /**
     * Verifies atomic event, snapshot, delivery, and outbox creation plus replay and hash-conflict semantics.
     * This matters because API acceptance is safe only when work is durable and key reuse cannot change meaning.
     */
    @Test
    void eventSubmissionCreatesDurableDeliveryAndOutboxAndHonorsIdempotency() throws Exception {
        createDestination("invoice.created");
        UUID tenantId = UUID.randomUUID();
        String idempotencyKey = "idem-" + UUID.randomUUID();

        String acceptedJson = postEvent(tenantId, idempotencyKey, "invoice.created", "{\"invoiceId\":\"inv-1\"}")
            .andExpect(status().isAccepted())
            .andExpect(jsonPath("$.status").value("ACCEPTED"))
            .andExpect(jsonPath("$.idempotentReplay").value(false))
            .andExpect(jsonPath("$.deliveries", hasSize(1)))
            .andExpect(jsonPath("$.deliveries[0].status").value("PENDING"))
            .andExpect(jsonPath("$.deliveries[0].outboxStatus").value("PENDING"))
            .andReturn()
            .getResponse()
            .getContentAsString();
        JsonNode accepted = objectMapper.readTree(acceptedJson);

        String eventId = accepted.get("eventId").asText();
        String deliveryId = accepted.get("deliveries").get(0).get("deliveryId").asText();

        postEvent(tenantId, idempotencyKey, "invoice.created", "{\"invoiceId\":\"inv-1\"}")
            .andExpect(status().isAccepted())
            .andExpect(jsonPath("$.eventId").value(eventId))
            .andExpect(jsonPath("$.idempotentReplay").value(true));

        postEvent(tenantId, idempotencyKey, "invoice.created", "{\"invoiceId\":\"different\"}")
            .andExpect(status().isConflict());

        mvc.perform(get("/events/{eventId}", eventId))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.eventId").value(eventId))
            .andExpect(jsonPath("$.deliveries[0].deliveryId").value(deliveryId));

        mvc.perform(get("/deliveries/{deliveryId}", deliveryId))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.deliveryId").value(deliveryId))
            .andExpect(jsonPath("$.status").value("PENDING"))
            .andExpect(jsonPath("$.outboxStatus").value("PENDING"))
            .andExpect(jsonPath("$.destinationUrl").value("http://localhost:18080/mock/invoices"))
            .andExpect(jsonPath("$.receiverIdempotencyKey").value("relayhub-delivery-" + deliveryId))
            .andExpect(jsonPath("$.attempts", hasSize(0)));
    }

    /**
     * Verifies that destination registration rejects arbitrary external URLs.
     * This matters because external egress remains forbidden until the deferred SSRF controls exist.
     */
    @Test
    void destinationRegistrationRejectsArbitraryUrls() throws Exception {
        mvc.perform(post("/destinations")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {
                      "name": "bad",
                      "mockPath": "https://example.com/webhook",
                      "eventTypes": ["invoice.created"]
                    }
                    """))
            .andExpect(status().isBadRequest());
    }

    private void createDestination(String eventType) throws Exception {
        mvc.perform(post("/destinations")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {
                      "name": "local-invoices",
                      "mockPath": "/mock/invoices",
                      "eventTypes": ["%s"],
                      "secretRef": "demo/local-invoices",
                      "secretVersion": "v1",
                      "signingVersion": "v1"
                    }
                    """.formatted(eventType)))
            .andExpect(status().isCreated())
            .andExpect(jsonPath("$.url").value("http://localhost:18080/mock/invoices"));
    }

    private org.springframework.test.web.servlet.ResultActions postEvent(
        UUID tenantId,
        String idempotencyKey,
        String eventType,
        String payloadJson
    ) throws Exception {
        return mvc.perform(post("/events")
            .contentType(MediaType.APPLICATION_JSON)
            .content("""
                {
                  "tenantId": "%s",
                  "idempotencyKey": "%s",
                  "eventType": "%s",
                  "payload": %s
                }
                """.formatted(tenantId, idempotencyKey, eventType, payloadJson)));
    }
}
