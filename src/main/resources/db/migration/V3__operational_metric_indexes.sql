CREATE INDEX deliveries_pending_age_idx
    ON deliveries (created_at, delivery_id)
    WHERE status = 'PENDING';
