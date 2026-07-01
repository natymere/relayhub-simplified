package com.relayhub.observability;

import com.relayhub.config.RelayHubProperties;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("relayhubKafkaHealthIndicator")
public class KafkaReadinessHealthIndicator implements HealthIndicator {
    private final RelayHubProperties properties;

    public KafkaReadinessHealthIndicator(RelayHubProperties properties) {
        this.properties = properties;
    }

    @Override
    public Health health() {
        if (!properties.queue().enabled()) {
            return Health.up().withDetail("queue", "disabled").build();
        }
        long timeoutMs = properties.kafka().adminTimeoutMs();
        Map<String, Object> config = Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.kafka().bootstrapServers(),
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.toIntExact(timeoutMs),
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Math.toIntExact(timeoutMs),
            AdminClientConfig.CLIENT_ID_CONFIG, "relayhub-readiness"
        );
        try (Admin admin = Admin.create(config)) {
            admin.describeCluster().clusterId().get(timeoutMs, TimeUnit.MILLISECONDS);
            return Health.up().build();
        } catch (Exception exception) {
            return Health.down().build();
        }
    }
}
