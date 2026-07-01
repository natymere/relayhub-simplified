package com.relayhub.observability;

import java.time.Instant;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Repository;

@Repository
public class OperationalMetricsRepository {
    private final Jdbi jdbi;

    public OperationalMetricsRepository(Jdbi jdbi) {
        this.jdbi = jdbi;
    }

    public OperationalSnapshot snapshot(Instant now) {
        return jdbi.withHandle(handle -> handle.createQuery("""
                SELECT
                    (SELECT count(*) FROM deliveries WHERE status = 'PENDING') AS pending_deliveries,
                    (
                        SELECT COALESCE(
                            EXTRACT(EPOCH FROM (CAST(:now AS timestamptz) - min(created_at))),
                            0
                        )
                        FROM deliveries
                        WHERE status = 'PENDING'
                    ) AS oldest_pending_age_seconds,
                    (SELECT count(*) FROM deliveries WHERE status = 'RETRY_WAITING') AS retry_backlog,
                    (
                        SELECT count(*)
                        FROM outbox_messages
                        WHERE status = 'PENDING'
                    ) AS outbox_backlog,
                    (SELECT count(*) FROM dead_letters) AS dead_letter_count
                """)
            .bind("now", now)
            .map((rs, ctx) -> new OperationalSnapshot(
                rs.getLong("pending_deliveries"),
                Math.max(0, rs.getLong("oldest_pending_age_seconds")),
                rs.getLong("retry_backlog"),
                rs.getLong("outbox_backlog"),
                rs.getLong("dead_letter_count")
            ))
            .one());
    }
}
