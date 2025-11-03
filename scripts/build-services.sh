#!/bin/bash

echo "Building Kafka Event Processing Services..."

# Check if Maven is installed
if ! command -v mvn &> /dev/null; then
    echo "Error: Maven is not installed. Please install Maven first."
    exit 1
fi

# Check if JDK 17 is installed
if ! command -v java &> /dev/null; then
    echo "Error: Java is not installed. Please install JDK 17 first."
    exit 1
fi

JAVA_VERSION=$(java -version 2>&1 | awk -F '"' '/version/ {print $2}' | cut -d'.' -f1)

if [ "$JAVA_VERSION" -lt 17 ]; then
    echo "Error: JDK 17 or higher is required. Current version: $(java -version 2>&1 | head -n 1)"
    exit 1
fi

# Build Producer
echo "Building Producer service..."
cd producer
mvn clean install -DskipTests || exit 1
echo "✓ Producer service built successfully"
cd ..

# Build Streams
echo "Building Streams processor..."
cd streams
mvn clean install -DskipTests || exit 1
echo "✓ Streams processor built successfully"
cd ..

# Build Consumer
echo "Building Consumer service..."
cd consumer
mvn clean install -DskipTests || exit 1
echo "✓ Consumer service built successfully"
cd ..

# Build Dashboard
echo "Building Dashboard..."
cd dashboard
if command -v npm &> /dev/null; then
    npm install || exit 1
    echo "✓ Dashboard dependencies installed"
else
    echo "⚠ npm not found. Skipping dashboard build."
fi
cd ..

echo ""
echo "=========================================="
echo "All services built successfully!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "1. Start services: ./scripts/run-services.sh"
echo "2. Run tests: ./scripts/run-tests.sh"
echo "=========================================="

