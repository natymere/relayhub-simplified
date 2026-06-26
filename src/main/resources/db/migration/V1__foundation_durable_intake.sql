CREATE TABLE inbound_events (
    event_id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request_hash text NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'ACCEPTED',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT inbound_events_status_check CHECK (status IN ('ACCEPTED')),
    CONSTRAINT inbound_events_idempotency_unique UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX inbound_events_tenant_created_idx
    ON inbound_events (tenant_id, created_at DESC);

CREATE TABLE destinations (
    destination_id uuid PRIMARY KEY,
    name text NOT NULL,
    mock_path text NOT NULL,
    url text NOT NULL,
    event_types jsonb NOT NULL,
    secret_ref text,
    secret_version text,
    signing_version text NOT NULL DEFAULT 'v1',
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT destinations_mock_path_check CHECK (
        mock_path LIKE '/%'
        AND mock_path NOT LIKE '//%'
        AND position('://' IN mock_path) = 0
        AND position('..' IN mock_path) = 0
        AND position('?' IN mock_path) = 0
        AND position('#' IN mock_path) = 0
    ),
    CONSTRAINT destinations_event_types_check CHECK (
        jsonb_typeof(event_types) = 'array'
        AND jsonb_array_length(event_types) > 0
    )
);

CREATE INDEX destinations_enabled_idx
    ON destinations (enabled);

CREATE INDEX destinations_event_types_gin_idx
    ON destinations USING gin (event_types);

CREATE TABLE deliveries (
    delivery_id uuid PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES inbound_events (event_id) ON DELETE RESTRICT,
    destination_id uuid NOT NULL REFERENCES destinations (destination_id) ON DELETE RESTRICT,
    status text NOT NULL DEFAULT 'PENDING',
    attempt_count integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz,
    locked_by text,
    lock_token uuid,
    lock_expires_at timestamptz,
    version bigint NOT NULL DEFAULT 0,
    destination_url text NOT NULL,
    destination_secret_ref text,
    destination_secret_version text,
    signing_version text NOT NULL,
    payload jsonb NOT NULL,
    payload_hash text NOT NULL,
    receiver_idempotency_key text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT deliveries_status_check CHECK (
        status IN (
            'PENDING',
            'IN_PROGRESS',
            'RETRY_WAITING',
            'SUCCEEDED',
            'FAILED_PERMANENT',
            'DEAD_LETTERED',
            'CANCELLED'
        )
    ),
    CONSTRAINT deliveries_attempt_count_check CHECK (attempt_count >= 0),
    CONSTRAINT deliveries_lease_fields_check CHECK (
        (
            locked_by IS NULL
            AND lock_token IS NULL
            AND lock_expires_at IS NULL
        )
        OR (
            locked_by IS NOT NULL
            AND lock_token IS NOT NULL
            AND lock_expires_at IS NOT NULL
        )
    ),
    CONSTRAINT deliveries_receiver_idempotency_unique UNIQUE (receiver_idempotency_key)
);

CREATE INDEX deliveries_event_idx
    ON deliveries (event_id);

CREATE INDEX deliveries_status_idx
    ON deliveries (status);

CREATE TABLE delivery_attempts (
    attempt_id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries (delivery_id) ON DELETE RESTRICT,
    attempt_number integer NOT NULL,
    status text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    http_status integer,
    error_class text,
    error_message text,
    CONSTRAINT delivery_attempts_attempt_number_check CHECK (attempt_number > 0),
    CONSTRAINT delivery_attempts_status_check CHECK (
        status IN (
            'RUNNING',
            'SUCCEEDED',
            'FAILED_RETRYABLE',
            'FAILED_PERMANENT',
            'ABANDONED'
        )
    ),
    CONSTRAINT delivery_attempts_unique_number UNIQUE (delivery_id, attempt_number)
);

CREATE INDEX delivery_attempts_delivery_idx
    ON delivery_attempts (delivery_id, attempt_number);

CREATE TABLE outbox_messages (
    outbox_id uuid PRIMARY KEY,
    logical_dedupe_key text NOT NULL,
    message_type text NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id uuid NOT NULL,
    topic text NOT NULL,
    kafka_key text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'PENDING',
    publish_attempt_count integer NOT NULL DEFAULT 0,
    next_publish_at timestamptz NOT NULL DEFAULT now(),
    locked_by text,
    lock_token uuid,
    lock_expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT outbox_messages_logical_dedupe_unique UNIQUE (logical_dedupe_key),
    CONSTRAINT outbox_messages_status_check CHECK (
        status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED')
    ),
    CONSTRAINT outbox_messages_attempt_count_check CHECK (publish_attempt_count >= 0),
    CONSTRAINT outbox_messages_topic_check CHECK (
        topic IN (
            'relayhub.delivery.requested.v1',
            'relayhub.delivery.deadlettered.v1'
        )
    ),
    CONSTRAINT outbox_messages_lease_fields_check CHECK (
        (
            locked_by IS NULL
            AND lock_token IS NULL
            AND lock_expires_at IS NULL
        )
        OR (
            locked_by IS NOT NULL
            AND lock_token IS NOT NULL
            AND lock_expires_at IS NOT NULL
        )
    )
);

CREATE INDEX outbox_messages_pending_idx
    ON outbox_messages (status, next_publish_at, created_at);

CREATE INDEX outbox_messages_aggregate_idx
    ON outbox_messages (aggregate_type, aggregate_id);
