INSERT INTO tenants (tenant_id, name)
VALUES ('00000000-0000-0000-0000-000000000001', 'demo-tenant')
ON CONFLICT (tenant_id) DO UPDATE
SET name = EXCLUDED.name,
    updated_at = now();

INSERT INTO webhook_destinations (
    destination_id,
    tenant_id,
    name,
    url,
    secret_ref,
    secret_version,
    enabled
)
VALUES (
    '00000000-0000-0000-0000-000000000101',
    '00000000-0000-0000-0000-000000000001',
    'local-mock-receiver',
    'http://localhost:18080/webhooks/demo',
    'demo/local-mock-receiver',
    'v1',
    true
)
ON CONFLICT (destination_id) DO UPDATE
SET name = EXCLUDED.name,
    url = EXCLUDED.url,
    secret_ref = EXCLUDED.secret_ref,
    secret_version = EXCLUDED.secret_version,
    enabled = EXCLUDED.enabled,
    updated_at = now();

INSERT INTO destination_event_types (destination_id, event_type)
VALUES
    ('00000000-0000-0000-0000-000000000101', 'invoice.created'),
    ('00000000-0000-0000-0000-000000000101', 'invoice.paid')
ON CONFLICT (destination_id, event_type) DO NOTHING;
