package com.relayhub.observability;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import com.relayhub.config.RelayHubProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class HealthReadinessIntegrationTest extends PostgresSpringBootTest {
    @Autowired
    MockMvc mvc;

    /**
     * Verifies that liveness and readiness are UP with PostgreSQL available and optional queue processing disabled.
     * This matters because liveness must describe the process while readiness reflects only required dependencies.
     */
    @Test
    void livenessAndReadinessAreUpWhenQueueIsDisabledAndDatabaseIsAvailable() throws Exception {
        mvc.perform(get("/actuator/health/liveness"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("UP"));
        mvc.perform(get("/actuator/health/readiness"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("UP"));
    }

    /**
     * Verifies that an unavailable Kafka broker marks its readiness contribution DOWN without exposing connection details.
     * This matters because traffic should avoid an instance that cannot process queued work, without leaking configuration.
     */
    @Test
    void unavailableKafkaMakesItsReadinessContributionDownWithoutCredentials() {
        RelayHubProperties properties = propertiesWithKafka("127.0.0.1:1");
        var health = new KafkaReadinessHealthIndicator(properties).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails().toString())
            .doesNotContain("relayhub")
            .doesNotContain("password")
            .doesNotContain("127.0.0.1");
    }

    private static RelayHubProperties propertiesWithKafka(String bootstrapServers) {
        return new RelayHubProperties(
            new RelayHubProperties.Http(100, 100),
            new RelayHubProperties.MockReceiver("http://localhost:8080", 0),
            new RelayHubProperties.Queue(true),
            new RelayHubProperties.Kafka(bootstrapServers, "health-test", 100, 2, 100),
            new RelayHubProperties.Outbox(100, 1, 1_000, 500, 100),
            new RelayHubProperties.Delivery("worker", 1_000, 1, 1, 100, 100, 1),
            new RelayHubProperties.Retry(3, 100, 1_000, 100, 1),
            new RelayHubProperties.Observability(100)
        );
    }
}
