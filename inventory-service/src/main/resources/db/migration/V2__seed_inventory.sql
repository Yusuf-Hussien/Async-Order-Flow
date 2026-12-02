INSERT INTO inventory (product_id, available_quantity, updated_at) VALUES
    ('p-100', 10, now()),
    ('p-200', 0, now()),
    ('p-300', 5, now())
ON CONFLICT DO NOTHING;
