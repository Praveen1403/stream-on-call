# Kafka 4.4.0's own Connect runtime plus only the Postgres plugin from the Debezium image.
FROM apache/kafka:4.4.0
COPY --from=quay.io/debezium/connect:3.8.0.Final /kafka/connect/debezium-connector-postgres /opt/plugins/debezium-postgres
