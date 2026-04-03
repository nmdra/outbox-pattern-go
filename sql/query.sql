-- name: CreateOrder :exec
INSERT INTO orders (id, product_name, quantity) 
VALUES ($1, $2, $3);

-- name: CreateOutboxEvent :exec
INSERT INTO outbox_events (id, aggregate_type, aggregate_id, topic, payload) 
VALUES ($1, $2, $3, $4, $5);
