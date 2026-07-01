package com.relayhub.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.relayhub.PostgresSpringBootTest;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class OutboxLeaseRecoveryTest extends PostgresSpringBootTest {
    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    OutboxRepository repository;

    /**
     * Verifies that an expired outbox lease can be reclaimed and that its stale token can no longer mutate the row.
     * This matters because publisher crashes must be recoverable without allowing two owners to finalize one obligation.
     */
    @Test
    void expiredLeaseIsReclaimedAndStalePublisherCannotMutateIt() {
        UUID outboxId = UUID.randomUUID();
        UUID aggregateId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO outbox_messages (
                    outbox_id, logical_dedupe_key, message_type, aggregate_type, aggregate_id,
                    topic, kafka_key, payload
                )
                VALUES (?, ?, 'DELIVERY_REQUESTED', 'DELIVERY', ?,
                        'relayhub.delivery.requested.v1', ?, '{}'::jsonb)
                """,
            outboxId,
            "lease-test:" + outboxId,
            aggregateId,
            aggregateId.toString()
        );
        Instant now = Instant.now();
        OutboxMessage first = repository.claimNextDue(
            "publisher-a",
            UUID.randomUUID(),
            now,
            now.plusSeconds(10)
        ).orElseThrow();
        OutboxMessage recovered = repository.claimNextDue(
            "publisher-b",
            UUID.randomUUID(),
            now.plusSeconds(11),
            now.plusSeconds(21)
        ).orElseThrow();

        assertThat(repository.markPublished(first.outboxId(), first.lockToken(), now.plusSeconds(12))).isZero();
        assertThat(repository.releaseAfterFailure(
            first.outboxId(),
            first.lockToken(),
            now.plusSeconds(30),
            now.plusSeconds(12)
        )).isZero();
        assertThat(repository.markPublished(
            recovered.outboxId(),
            recovered.lockToken(),
            now.plusSeconds(12)
        )).isEqualTo(1);
    }
}
