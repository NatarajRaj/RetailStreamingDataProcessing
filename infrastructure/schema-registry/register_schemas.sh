#!/bin/bash

SCHEMA_REGISTRY_URL=http://localhost:8081

echo "Registering Order Schema..."

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data @"avro_schemas/order.avsc" \
  $SCHEMA_REGISTRY_URL/subjects/retail.orders-value/versions

echo "Registering Customer Schema..."

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data @"avro_schemas/customer.avsc" \
  $SCHEMA_REGISTRY_URL/subjects/retail.customers-value/versions

echo "Schemas registered."