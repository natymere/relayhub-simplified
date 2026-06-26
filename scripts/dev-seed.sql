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
    'local-mock-receiver',
    '/mock/demo',
    'http://localhost:18080/mock/demo',
    '["invoice.created", "invoice.paid"]'::jsonb,
    'demo/local-mock-receiver',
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
