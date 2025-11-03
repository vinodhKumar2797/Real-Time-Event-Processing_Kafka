#!/bin/bash

echo "Starting Kafka Event Processing Services..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "Error: Docker is not running. Please start Docker first."
    exit 1
fi

# Start infrastructure
echo "Starting infrastructure with Docker Compose..."
docker-compose up -d

echo "Waiting for services to be ready..."
sleep 30

# Check if services are up
echo "Checking service health..."
services=("kafka1" "kafka2" "kafka3" "schema-registry" "postgres" "redis" "prometheus" "grafana" "jaeger")

for service in "${services[@]}"; do
    if docker ps | grep -q "$service"; then
        echo "✓ $service is running"
    else
        echo "✗ $service is not running"
    fi
done

# Wait for Kafka Connect
echo "Waiting for Kafka Connect to be ready..."
for i in {1..30}; do
    if curl -s http://localhost:8083/connectors > /dev/null 2>&1; then
        echo "✓ Kafka Connect is ready"
        break
    fi
    if [ $i -eq 30 ]; then
        echo "✗ Kafka Connect failed to start"
        exit 1
    fi
    echo "Waiting for Kafka Connect... ($i/30)"
    sleep 2
done

# Install Debezium connector
echo "Installing Debezium connector..."
if [ -f "infra/kafka-connect/debezium-postgres-connector.json" ]; then
    curl -X POST http://localhost:8083/connectors \
        -H "Content-Type: application/json" \
        -d @infra/kafka-connect/debezium-postgres-connector.json
    echo "✓ Debezium connector installed"
else
    echo "✗ Debezium connector config not found"
fi

echo ""
echo "=========================================="
echo "Services are ready!"
echo "=========================================="
echo "Kafka Brokers: localhost:9092,9093,9094"
echo "Schema Registry: http://localhost:8081"
echo "Kafka Connect: http://localhost:8083"
echo "Prometheus: http://localhost:9090"
echo "Grafana: http://localhost:3000 (admin/admin)"
echo "Jaeger: http://localhost:16686"
echo "PostgreSQL: localhost:5432"
echo "Redis: localhost:6379"
echo ""
echo "Next steps:"
echo "1. Build services: ./scripts/build-services.sh"
echo "2. Run services: ./scripts/run-services.sh"
echo "3. Run load tests: cd load-tests/k6 && k6 run load-test.js"
echo "=========================================="

