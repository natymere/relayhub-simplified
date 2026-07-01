INSERT INTO destinations (
    destination_id,
    name,
    mock_path,
    url,
    event_types,
    secret_ref,
    secret_version,
    signing_version,
    enabled
)
VALUES (
    '00000000-0000-0000-0000-000000000101',
    'local-success-receiver',
    '/mock/demo',
    'http://localhost:8080/mock/demo',
    '["invoice.created", "invoice.paid", "demo.success"]'::jsonb,
    'demo/local-success-receiver',
    'v1',
    'v1',
    true
)
ON CONFLICT (destination_id) DO UPDATE
SET name = EXCLUDED.name,
    mock_path = EXCLUDED.mock_path,
    url = EXCLUDED.url,
    event_types = EXCLUDED.event_types,
    secret_ref = EXCLUDED.secret_ref,
    secret_version = EXCLUDED.secret_version,
    signing_version = EXCLUDED.signing_version,
    enabled = EXCLUDED.enabled,
    updated_at = now();

INSERT INTO destinations (
    destination_id,
    name,
    mock_path,
    url,
    event_types,
    signing_version,
    enabled
)
VALUES
    (
        '00000000-0000-0000-0000-000000000102',
        'local-retry-once-receiver',
        '/mock/transient-once',
        'http://localhost:8080/mock/transient-once',
        '["demo.retry"]'::jsonb,
        'v1',
        true
    ),
    (
        '00000000-0000-0000-0000-000000000103',
        'local-permanent-failure-receiver',
        '/mock/status-400',
        'http://localhost:8080/mock/status-400',
        '["demo.permanent"]'::jsonb,
        'v1',
        true
    ),
    (
        '00000000-0000-0000-0000-000000000104',
        'local-retry-exhaustion-receiver',
        '/mock/status-503',
        'http://localhost:8080/mock/status-503',
        '["demo.exhausted"]'::jsonb,
        'v1',
        true
    )
ON CONFLICT (destination_id) DO UPDATE
SET name = EXCLUDED.name,
    mock_path = EXCLUDED.mock_path,
    url = EXCLUDED.url,
    event_types = EXCLUDED.event_types,
    signing_version = EXCLUDED.signing_version,
    enabled = EXCLUDED.enabled,
    updated_at = now();
