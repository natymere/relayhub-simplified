package com.relayhub.retry;

import com.relayhub.outbox.OutboxRepository;
import java.time.Instant;
import java.util.List;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Repository;

@Repository
public class RetryRepository {
    private final Jdbi jdbi;
    private final OutboxRepository outboxRepository;

    public RetryRepository(Jdbi jdbi, OutboxRepository outboxRepository) {
        this.jdbi = jdbi;
        this.outboxRepository = outboxRepository;
    }

    public int enqueueDue(Instant now, int batchSize) {
        return jdbi.inTransaction(handle -> {
            List<DueRetry> due = handle.createQuery("""
                    SELECT delivery_id, event_id, destination_id, attempt_count + 1 AS next_attempt_number
                    FROM deliveries
                    WHERE status = 'RETRY_WAITING'
                      AND next_attempt_at <= :now
                    ORDER BY next_attempt_at, delivery_id
                    FOR UPDATE SKIP LOCKED
                    LIMIT :batchSize
                    """)
                .bind("now", now)
                .bind("batchSize", batchSize)
                .map((rs, ctx) -> new DueRetry(
                    rs.getObject("delivery_id", java.util.UUID.class),
                    rs.getObject("event_id", java.util.UUID.class),
                    rs.getObject("destination_id", java.util.UUID.class),
                    rs.getInt("next_attempt_number")
                ))
                .list();

            int enqueued = 0;
            for (DueRetry retry : due) {
                int updated = handle.createUpdate("""
                        UPDATE deliveries
                        SET status = 'PENDING',
                            next_attempt_at = NULL,
                            version = version + 1,
                            updated_at = :now
                        WHERE delivery_id = :deliveryId
                          AND status = 'RETRY_WAITING'
                          AND next_attempt_at <= :now
                        """)
                    .bind("deliveryId", retry.deliveryId())
                    .bind("now", now)
                    .execute();
                if (updated == 1) {
                    outboxRepository.insertDeliveryRequested(
                        handle,
                        retry.eventId(),
                        retry.destinationId(),
                        retry.deliveryId(),
                        retry.nextAttemptNumber(),
                        now
                    );
                    enqueued++;
                }
            }
            return enqueued;
        });
    }
}
