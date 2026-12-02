CREATE TABLE inventory (
    product_id VARCHAR(255) PRIMARY KEY,
    available_quantity INT NOT NULL CHECK (available_quantity >= 0),
    updated_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE reservations (
    id UUID PRIMARY KEY,
    order_id UUID UNIQUE NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE reservation_items (
    id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL REFERENCES reservations(id),
    product_id VARCHAR(255) NOT NULL,
    quantity INT NOT NULL
);

CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id VARCHAR(255),
    topic VARCHAR(255),
    message_key VARCHAR(255),
    event_type VARCHAR(100),
    payload TEXT,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE processed_events (
    event_id VARCHAR(255) PRIMARY KEY,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_outbox_pending ON outbox_events(created_at) WHERE status = 'PENDING';
