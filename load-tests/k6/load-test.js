import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const errorRate = new Counter('error_rate');
const requestLatency = new Trend('request_latency');

export const options = {
  stages: [
    { duration: '2m', target: 100 },  // Ramp up to 100 users
    { duration: '5m', target: 100 },  // Stay at 100 users
    { duration: '2m', target: 200 },  // Ramp up to 200 users
    { duration: '5m', target: 200 },  // Stay at 200 users
    { duration: '2m', target: 0 },    // Ramp down to 0 users
  ],
  thresholds: {
    http_req_duration: ['p(95)<500', 'p(99)<1000'],
    http_req_failed: ['rate<0.05'],
    error_rate: ['count<100'],
  },
};

export default function () {
  const producerUrl = 'http://localhost:8080/api/v1/events';
  
  // Generate random order data
  const orderId = `order-${__ITER}-${Date.now()}`;
  const customerId = `customer-${Math.floor(Math.random() * 1000)}`;
  const totalAmount = (Math.random() * 1000 + 10).toFixed(2);

  const orderPayload = JSON.stringify({
    orderId: orderId,
    customerId: customerId,
    totalAmount: parseFloat(totalAmount),
    status: 'PENDING',
    timestamp: Date.now()
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
    },
  };

  const orderStart = Date.now();
  let orderResponse = http.post(`${producerUrl}/orders`, orderPayload, params);
  let orderLatency = Date.now() - orderStart;
  requestLatency.add(orderLatency);

  const orderSuccess = check(orderResponse, {
    'order created': (r) => r.status === 201,
    'response time < 500ms': (r) => r.timings.duration < 500,
  });

  if (!orderSuccess) {
    errorRate.add(1);
  }

  // Wait a bit then create payment
  sleep(1);

  const paymentPayload = JSON.stringify({
    paymentId: `payment-${__ITER}-${Date.now()}`,
    orderId: orderId,
    amount: parseFloat(totalAmount),
    status: 'AUTHORIZED',
    transactionId: `txn-${Date.now()}`,
    timestamp: Date.now()
  });

  const paymentStart = Date.now();
  let paymentResponse = http.post(`${producerUrl}/payments`, paymentPayload, params);
  let paymentLatency = Date.now() - paymentStart;
  requestLatency.add(paymentLatency);

  const paymentSuccess = check(paymentResponse, {
    'payment authorized': (r) => r.status === 201,
    'response time < 500ms': (r) => r.timings.duration < 500,
  });

  if (!paymentSuccess) {
    errorRate.add(1);
  }

  // Query the enriched order
  sleep(2);
  
  const queryStart = Date.now();
  let queryResponse = http.get(`http://localhost:8082/api/v1/orders/${orderId}`, params);
  let queryLatency = Date.now() - queryStart;
  requestLatency.add(queryLatency);

  const querySuccess = check(queryResponse, {
    'order retrieved': (r) => r.status === 200,
    'response time < 300ms': (r) => r.timings.duration < 300,
  });

  if (!querySuccess) {
    errorRate.add(1);
  }

  sleep(1);
}

