#!/bin/bash

KAFKA_CONTAINER=kafka
BOOTSTRAP_SERVER=localhost:9092

echo "Creating Kafka topics..."

create_topic () {
  docker exec -it $KAFKA_CONTAINER kafka-topics \
    --create \
    --if-not-exists \
    --topic $1 \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --partitions $2 \
    --replication-factor $3
}

# Core Topics
create_topic retail.orders 6 1
create_topic retail.payments 6 1
create_topic retail.inventory 6 1
create_topic retail.customers 6 1

# DLQ
create_topic retail.dlq 3 1

# Debezium internal topics
create_topic connect_configs 1 1
create_topic connect_offsets 1 1
create_topic connect_statuses 1 1

echo "Kafka topics created successfully."