CREATE TABLE orders (
    id           bigserial PRIMARY KEY,
    customer_id  int NOT NULL,
    amount_cents int NOT NULL,
    note         text,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- Debezium gets its own narrow role so a permission can be taken away without touching the app.
CREATE ROLE debezium REPLICATION LOGIN PASSWORD 'debezium-local';
GRANT SELECT ON orders TO debezium;
CREATE PUBLICATION orders_pub FOR TABLE orders;
