package com.relayhub.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.relayhub.PostgresSpringBootTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@AutoConfigureMockMvc
@ExtendWith(OutputCaptureExtension.class)
class StructuredLoggingIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    MockMvc mvc;

    /**
     * Verifies that intake emits structured identifiers while omitting payload, secret, and idempotency-key sentinels.
     * This matters because normal diagnostics must remain useful without leaking sensitive request material.
     */
    @Test
    void intakeLogContainsSafeStructuredIdentifiersButNotRequestSecrets(CapturedOutput output) throws Exception {
        String payloadSentinel = "payload-must-not-appear-" + UUID.randomUUID();
        String secretSentinel = "secret-must-not-appear-" + UUID.randomUUID();
        String idempotencySentinel = "idempotency-must-not-appear-" + UUID.randomUUID();
        String eventType = "logging." + UUID.randomUUID();

        mvc.perform(post("/destinations")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {
                      "name": "safe-logging",
                      "mockPath": "/mock/safe-logging",
                      "eventTypes": ["%s"],
                      "secretRef": "%s"
                    }
                    """.formatted(eventType, secretSentinel)))
            .andExpect(status().isCreated());

        mvc.perform(post("/events")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {
                      "tenantId": "%s",
                      "idempotencyKey": "%s",
                      "eventType": "%s",
                      "payload": {"sentinel":"%s"}
                    }
                    """.formatted(UUID.randomUUID(), idempotencySentinel, eventType, payloadSentinel)))
            .andExpect(status().isAccepted());

        assertThat(output.getOut())
            .contains("\"event_id\"")
            .contains("\"outcome\":\"accepted\"")
            .doesNotContain(payloadSentinel)
            .doesNotContain(secretSentinel)
            .doesNotContain(idempotencySentinel);
    }
}
