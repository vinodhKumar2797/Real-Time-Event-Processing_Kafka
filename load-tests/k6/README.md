# Load Tests

## Prerequisites

Install k6:
```bash
# macOS
brew install k6

# Linux
sudo apt-key adv --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
echo "deb https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt-get update
sudo apt-get install k6

# Docker
docker pull grafana/k6
```

## Running Load Tests

### Basic Load Test
```bash
k6 run load-test.js
```

### Load Test with Output to InfluxDB
```bash
k6 run --out influxdb=http://localhost:8086/k6 load-test.js
```

### Smoke Test (Light Load)
```bash
k6 run --vus 10 --duration 1m load-test.js
```

### Stress Test
```bash
k6 run --vus 500 --duration 10m load-test.js
```

## Expected Results

- **Throughput**: 5000+ requests/second
- **P95 Latency**: < 500ms
- **P99 Latency**: < 1000ms
- **Error Rate**: < 5%

## Metrics Collected

- Request latency (P50, P95, P99)
- Error rate
- Throughput
- Response times by endpoint

