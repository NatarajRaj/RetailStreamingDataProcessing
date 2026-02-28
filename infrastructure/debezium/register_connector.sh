#!/bin/bash

CONNECT_URL=http://localhost:8083

echo "Registering Debezium Connector..."

curl -X POST \
  -H "Content-Type: application/json" \
  --data @retail-connector.json \
  $CONNECT_URL/connectors

echo "Connector registered."