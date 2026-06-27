ALTER TABLE deliveries
    ADD CONSTRAINT deliveries_state_fields_check CHECK (
        (
            status = 'IN_PROGRESS'
            AND locked_by IS NOT NULL
            AND lock_token IS NOT NULL
            AND lock_expires_at IS NOT NULL
            AND next_attempt_at IS NULL
        )
        OR (
            status = 'RETRY_WAITING'
            AND locked_by IS NULL
            AND lock_token IS NULL
            AND lock_expires_at IS NULL
            AND next_attempt_at IS NOT NULL
        )
        OR (
            status NOT IN ('IN_PROGRESS', 'RETRY_WAITING')
            AND locked_by IS NULL
            AND lock_token IS NULL
            AND lock_expires_at IS NULL
            AND next_attempt_at IS NULL
        )
    );

CREATE UNIQUE INDEX delivery_attempts_one_running_idx
    ON delivery_attempts (delivery_id)
    WHERE status = 'RUNNING';

CREATE INDEX deliveries_due_retry_idx
    ON deliveries (next_attempt_at, delivery_id)
    WHERE status = 'RETRY_WAITING';

CREATE INDEX deliveries_expired_lease_idx
    ON deliveries (lock_expires_at, delivery_id)
    WHERE status = 'IN_PROGRESS';

CREATE INDEX outbox_messages_expired_lease_idx
    ON outbox_messages (lock_expires_at, outbox_id)
    WHERE status = 'PENDING' AND lock_token IS NOT NULL;

CREATE TABLE invalid_kafka_messages (
    invalid_message_id uuid PRIMARY KEY,
    source_topic text NOT NULL,
    source_partition integer NOT NULL,
    source_offset bigint NOT NULL,
    reason_code text NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT invalid_kafka_messages_source_check CHECK (
        source_partition >= 0 AND source_offset >= 0
    ),
    CONSTRAINT invalid_kafka_messages_reason_check CHECK (
        length(trim(reason_code)) > 0
    ),
    CONSTRAINT invalid_kafka_messages_source_unique UNIQUE (
        source_topic,
        source_partition,
        source_offset
    )
);

CREATE TABLE dead_letters (
    dead_letter_id uuid PRIMARY KEY,
    source_type text NOT NULL,
    delivery_id uuid REFERENCES deliveries (delivery_id) ON DELETE RESTRICT,
    invalid_message_id uuid REFERENCES invalid_kafka_messages (invalid_message_id) ON DELETE RESTRICT,
    reason_code text NOT NULL,
    attempt_count integer,
    created_at timestamptz NOT NULL,
    CONSTRAINT dead_letters_source_type_check CHECK (
        source_type IN ('DELIVERY', 'KAFKA_MESSAGE')
    ),
    CONSTRAINT dead_letters_source_check CHECK (
        (
            source_type = 'DELIVERY'
            AND delivery_id IS NOT NULL
            AND invalid_message_id IS NULL
            AND attempt_count IS NOT NULL
        )
        OR (
            source_type = 'KAFKA_MESSAGE'
            AND delivery_id IS NULL
            AND invalid_message_id IS NOT NULL
            AND attempt_count IS NULL
        )
    ),
    CONSTRAINT dead_letters_attempt_count_check CHECK (
        attempt_count IS NULL OR attempt_count >= 0
    ),
    CONSTRAINT dead_letters_reason_check CHECK (
        length(trim(reason_code)) > 0
    )
);

CREATE UNIQUE INDEX dead_letters_delivery_unique_idx
    ON dead_letters (delivery_id)
    WHERE delivery_id IS NOT NULL;

CREATE UNIQUE INDEX dead_letters_invalid_message_unique_idx
    ON dead_letters (invalid_message_id)
    WHERE invalid_message_id IS NOT NULL;
