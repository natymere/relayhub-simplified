package com.relayhub.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.relayhub.PostgresSpringBootTest;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

class DeadLetterRepositoryTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    InvalidKafkaMessageService invalidKafkaMessageService;

    /**
     * Verifies idempotent poison-record disposition into one invalid record, dead letter, and safe DLQ outbox row.
     * This matters because replayed offsets must not duplicate evidence or persist unrestricted message content.
     */
    @Test
    void invalidKafkaDispositionAndDlqOutboxAreIdempotentAndSafe() {
        invalidKafkaMessageService.dispose("relayhub.delivery.requested.v1", 0, 17, "MALFORMED_JSON");
        invalidKafkaMessageService.dispose("relayhub.delivery.requested.v1", 0, 17, "MALFORMED_JSON");

        assertThat(count("invalid_kafka_messages")).isEqualTo(1);
        assertThat(count("dead_letters")).isEqualTo(1);
        assertThat(count("outbox_messages")).isEqualTo(1);
        String payload = jdbc.queryForObject("SELECT payload::text FROM outbox_messages", String.class);
        assertThat(payload)
            .contains("MALFORMED_JSON")
            .doesNotContain("payload")
            .doesNotContain("secret")
            .doesNotContain("authorization");
    }

    /**
     * Verifies constraints on Kafka source coordinates and dead-letter source shape.
     * This matters because each dead letter needs valid, unambiguous provenance for investigation.
     */
    @Test
    void invalidSourceCoordinatesAndDeadLetterSourceShapeAreConstrained() {
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO invalid_kafka_messages (
                    invalid_message_id, source_topic, source_partition, source_offset, reason_code, created_at
                )
                VALUES (?, 'topic', -1, 0, 'BAD', ?)
                """, UUID.randomUUID(), Instant.now()))
            .isInstanceOf(DataAccessException.class);

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO dead_letters (
                    dead_letter_id, source_type, reason_code, created_at
                )
                VALUES (?, 'DELIVERY', 'BAD', ?)
                """, UUID.randomUUID(), Instant.now()))
            .isInstanceOf(DataAccessException.class);
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }
}
