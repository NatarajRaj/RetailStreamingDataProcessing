#!/bin/bash

CONNECT_URL=http://localhost:8083
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Registering Debezium Connector..."

curl -X POST \
  -H "Content-Type: application/json" \
  --data @"$SCRIPT_DIR/retail-connector.json" \
  $CONNECT_URL/connectors

echo "Connector registered."
