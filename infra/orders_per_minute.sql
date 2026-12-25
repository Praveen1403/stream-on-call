SET 'pipeline.name' = 'orders-per-minute';

CREATE TABLE orders (
    id           BIGINT,
    amount_cents INT,
    created_at   TIMESTAMP_LTZ(3),
    WATERMARK FOR created_at AS created_at - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'shop.public.orders',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id' = 'orders-per-minute',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE orders_per_minute (
    window_start TIMESTAMP_LTZ(3),
    orders       BIGINT,
    amount_cents BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders_per_minute',
    'properties.bootstrap.servers' = 'kafka:19092',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

INSERT INTO orders_per_minute
SELECT window_start, COUNT(*), SUM(CAST(amount_cents AS BIGINT))
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(created_at), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end;
