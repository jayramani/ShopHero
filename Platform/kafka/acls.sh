#!/usr/bin/env bash
set -euo pipefail

BROKER_CONTAINER="kafka-east"
BOOTSTRAP_SERVER="kafka-east:29094"

echo ">>> Writing admin client properties inside broker container..."
docker exec "${BROKER_CONTAINER}" bash -c 'cat > /tmp/admin-client.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="admin" \
  password="admin-secret";
EOF'


echo ">>> ACLs for User:producer (orders producer)..."
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:producer" \
  --operation CREATE \
  --operation WRITE \
  --operation DESCRIBE \
  --topic orders


echo ">>> ACLs for User:flink (Flink job)..."

# Read side: orders, products
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:flink" \
  --operation READ \
  --operation CREATE \
  --operation DESCRIBE \
  --topic orders \
  --topic products

# Write side: enriched-orders, dlt-orders
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:flink" \
  --operation WRITE \
  --operation CREATE \
  --operation DESCRIBE \
  --topic enriched-orders \
  --topic dlt-orders

# Consumer group for the Flink job
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:flink" \
  --operation READ \
  --group flink-order-guardrail


echo ">>> ACLs for User:connect (Kafka Connect)..."

# Internal config/offset/status topics
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:connect" \
  --operation READ \
  --operation WRITE \
  --operation CREATE \
  --operation DESCRIBE \
  --topic connect-configs \
  --topic connect-offsets \
  --topic connect-status

# Connect worker group
docker exec "${BROKER_CONTAINER}" kafka-acls \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --command-config /tmp/admin-client.properties \
  --add --allow-principal "User:connect" \
  --operation READ \
  --group connect-east

echo ">>> ACLs created (producer, flink, connect)."
