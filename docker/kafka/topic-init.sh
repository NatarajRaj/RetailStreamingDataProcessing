#!/bin/bash

echo "Creating Kafka topics..."

kafka-topics --create \
  --topic retail.orders \
  --bootstrap-server localhost:9092 \
  --partitions 6 \
  --replication-factor 1

kafka-topics --create \
  --topic retail.customers \
  --bootstrap-server localhost:9092 \
  --partitions 6 \
  --replication-factor 1

kafka-topics --create \
  --topic retail.inventory \
  --bootstrap-server localhost:9092 \
  --partitions 6 \
  --replication-factor 1

kafka-topics --create \
  --topic retail.dlq \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

echo "Kafka topics created."