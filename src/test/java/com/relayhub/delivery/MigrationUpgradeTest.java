package com.relayhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class MigrationUpgradeTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    /**
     * Verifies that a populated V1 schema upgrades through V3 without losing delivery state and gains the metric index.
     * This matters because operational migrations must preserve authoritative business obligations during deployment.
     */
    @Test
    void populatedV1DatabaseUpgradesToV3WithoutLosingDeliveryState() {
        Flyway.configure()
            .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
            .target(MigrationVersion.fromVersion("1"))
            .load()
            .migrate();

        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(
            POSTGRES.getJdbcUrl(),
            POSTGRES.getUsername(),
            POSTGRES.getPassword()
        ));
        UUID destinationId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deliveryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO destinations (
                    destination_id, name, mock_path, url, event_types, signing_version
                )
                VALUES (?, 'upgrade', '/mock/upgrade', 'http://localhost:18080/mock/upgrade',
                        '["upgrade.test"]'::jsonb, 'v1')
                """, destinationId);
        jdbc.update("""
                INSERT INTO inbound_events (
                    event_id, tenant_id, idempotency_key, request_hash, event_type, payload
                )
                VALUES (?, ?, ?, ?, 'upgrade.test', '{"upgrade":true}'::jsonb)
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
                VALUES (?, ?, ?, 'http://localhost:18080/mock/upgrade', 'v1',
                        '{"upgrade":true}'::jsonb, ?, ?)
                """,
            deliveryId,
            eventId,
            destinationId,
            "hash-" + deliveryId,
            "relayhub-delivery-" + deliveryId
        );

        Flyway.configure()
            .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
            .load()
            .migrate();

        assertThat(jdbc.queryForObject(
            "SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank DESC LIMIT 1",
            String.class
        )).isEqualTo("3");
        assertThat(jdbc.queryForObject(
            "SELECT status FROM deliveries WHERE delivery_id = ?",
            String.class,
            deliveryId
        )).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM pg_indexes WHERE indexname = 'deliveries_pending_age_idx'",
            Integer.class
        )).isEqualTo(1);
    }
}
