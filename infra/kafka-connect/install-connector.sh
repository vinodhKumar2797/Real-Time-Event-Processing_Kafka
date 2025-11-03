#!/bin/bash

# Wait for Kafka Connect to be ready
echo "Waiting for Kafka Connect to be ready..."
until curl -s http://localhost:8083/connectors > /dev/null; do
    echo "Waiting for Kafka Connect..."
    sleep 5
done

echo "Kafka Connect is ready!"

# Install Debezium PostgreSQL connector
echo "Installing Debezium PostgreSQL connector..."
curl -X POST http://localhost:8083/connector-plugins \
    -H "Content-Type: application/json" \
    -d '{
        "name": "debezium-postgresql-connector",
        "plugin": "io.debezium.connector.postgresql.PostgresConnector"
    }' || true

# Wait for plugin to be installed
sleep 5

# Create connector
echo "Creating Debezium connector..."
curl -X POST http://localhost:8083/connectors \
    -H "Content-Type: application/json" \
    -d @debezium-postgres-connector.json

echo "Connector created!"

# Check connector status
echo "Checking connector status..."
curl -s http://localhost:8083/connectors/debezium-postgres-connector/status | jq .

