package com.relayhub.dlq;

import com.relayhub.outbox.OutboxRepository;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.jdbi.v3.core.Jdbi;
import org.springframework.stereotype.Service;

@Service
public class InvalidKafkaMessageService {
    private final Jdbi jdbi;
    private final DeadLetterRepository deadLetterRepository;
    private final OutboxRepository outboxRepository;
    private final Clock clock;

    public InvalidKafkaMessageService(
        Jdbi jdbi,
        DeadLetterRepository deadLetterRepository,
        OutboxRepository outboxRepository,
        Clock clock
    ) {
        this.jdbi = jdbi;
        this.deadLetterRepository = deadLetterRepository;
        this.outboxRepository = outboxRepository;
        this.clock = clock;
    }

    public void dispose(String topic, int partition, long offset, String reasonCode) {
        Instant now = clock.instant();
        jdbi.useTransaction(handle -> {
            InvalidKafkaMessageRecord invalidMessage = handle.createQuery("""
                    INSERT INTO invalid_kafka_messages (
                        invalid_message_id,
                        source_topic,
                        source_partition,
                        source_offset,
                        reason_code,
                        created_at
                    )
                    VALUES (
                        :invalidMessageId,
                        :sourceTopic,
                        :sourcePartition,
                        :sourceOffset,
                        :reasonCode,
                        :createdAt
                    )
                    ON CONFLICT (source_topic, source_partition, source_offset)
                    DO UPDATE SET source_topic = EXCLUDED.source_topic
                    RETURNING *
                    """)
                .bind("invalidMessageId", UUID.randomUUID())
                .bind("sourceTopic", topic)
                .bind("sourcePartition", partition)
                .bind("sourceOffset", offset)
                .bind("reasonCode", reasonCode)
                .bind("createdAt", now)
                .map((rs, ctx) -> new InvalidKafkaMessageRecord(
                    rs.getObject("invalid_message_id", UUID.class),
                    rs.getString("source_topic"),
                    rs.getInt("source_partition"),
                    rs.getLong("source_offset"),
                    rs.getString("reason_code"),
                    rs.getTimestamp("created_at").toInstant()
                ))
                .one();
            DeadLetterRecord deadLetter = deadLetterRepository.createForInvalidMessage(handle, invalidMessage, now);
            outboxRepository.insertDeadLettered(handle, deadLetter, invalidMessage);
        });
    }
}
