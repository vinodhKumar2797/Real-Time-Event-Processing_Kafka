#!/bin/bash

echo "Running Kafka Event Processing Services..."

# Check if JARs exist
if [ ! -f "producer/target/producer-service-1.0.0.jar" ] || \
   [ ! -f "streams/target/streams-processor-1.0.0.jar" ] || \
   [ ! -f "consumer/target/consumer-service-1.0.0.jar" ]; then
    echo "Error: Service JARs not found. Please run ./scripts/build-services.sh first."
    exit 1
fi

# Function to cleanup on exit
cleanup() {
    echo "Shutting down services..."
    kill $PRODUCER_PID $STREAMS_PID $CONSUMER_PID 2>/dev/null
    exit 0
}

trap cleanup SIGINT SIGTERM

# Start Producer
echo "Starting Producer service on port 8080..."
cd producer
java -jar target/producer-service-1.0.0.jar &
PRODUCER_PID=$!
cd ..

# Wait a bit
sleep 5

# Start Streams
echo "Starting Streams processor on port 8081..."
cd streams
java -jar target/streams-processor-1.0.0.jar &
STREAMS_PID=$!
cd ..

# Wait a bit
sleep 5

# Start Consumer
echo "Starting Consumer service on port 8082..."
cd consumer
java -jar target/consumer-service-1.0.0.jar &
CONSUMER_PID=$!
cd ..

# Start Dashboard (optional)
if [ -d "dashboard/node_modules" ]; then
    echo "Starting Dashboard on port 3000..."
    cd dashboard
    npm run dev > /dev/null 2>&1 &
    DASHBOARD_PID=$!
    cd ..
fi

echo ""
echo "=========================================="
echo "All services are running!"
echo "=========================================="
echo "Producer: http://localhost:8080"
echo "Streams: http://localhost:8081"
echo "Consumer: http://localhost:8082"
if [ -n "$DASHBOARD_PID" ]; then
    echo "Dashboard: http://localhost:3000"
fi
echo ""
echo "Press Ctrl+C to stop all services"
echo "=========================================="

# Wait for services
wait

