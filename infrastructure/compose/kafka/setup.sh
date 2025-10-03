#!/bin/bash

set -e

echo "Initializing Kafka topics and consumer groups..."

# Create e-commerce topics
docker exec lake-kafka kafka-topics --create --if-not-exists \
  --bootstrap-server kafka:29092 \
  --partitions 3 --replication-factor 1 \
  --topic ecommerce.customers \
  --config cleanup.policy=compact \
  --config retention.ms=604800000

docker exec lake-kafka kafka-topics --create --if-not-exists \
  --bootstrap-server kafka:29092 \
  --partitions 3 --replication-factor 1 \
  --topic ecommerce.products \
  --config cleanup.policy=compact \
  --config retention.ms=604800000

docker exec lake-kafka kafka-topics --create --if-not-exists \
  --bootstrap-server kafka:29092 \
  --partitions 6 --replication-factor 1 \
  --topic ecommerce.orders \
  --config retention.ms=2592000000


echo "Topics created successfully"
docker exec lake-kafka kafka-topics --list --bootstrap-server kafka:29092

# Initialize consumer groups
echo "Initializing consumer groups..."

docker exec lake-kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic ecommerce.customers \
  --group bronze-layer-consumer \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000 > /dev/null 2>&1 || true

docker exec lake-kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic ecommerce.products \
  --group silver-layer-consumer \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000 > /dev/null 2>&1 || true

docker exec lake-kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic ecommerce.orders \
  --group gold-layer-consumer \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000 > /dev/null 2>&1 || true

echo "Consumer groups initialized successfully"
docker exec lake-kafka kafka-consumer-groups --list --bootstrap-server kafka:29092