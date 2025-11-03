import React, { useEffect, useState } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ResponsiveContainer, Card, CardContent, Typography } from 'recharts';
import axios from 'axios';

interface Metrics {
  timestamp: string;
  throughput: number;
  consumerLag: number;
  publishSuccess: number;
  publishFailure: number;
  dlqCount: number;
  p95Latency: number;
}

export default function Dashboard() {
  const [metrics, setMetrics] = useState<Metrics[]>([]);
  const [errorCount, setErrorCount] = useState(0);
  const [recentEvents, setRecentEvents] = useState<any[]>([]);

  useEffect(() => {
    const interval = setInterval(() => {
      fetchMetrics();
    }, 5000);

    fetchMetrics();
    return () => clearInterval(interval);
  }, []);

  const fetchMetrics = async () => {
    try {
      // Fetch from Prometheus API or custom metrics endpoint
      const response = await axios.get('http://localhost:9090/api/v1/query', {
        params: {
          query: 'rate(kafka_server_brokertopicmetrics_messagesinpersec[5m])'
        }
      });

      const data = response.data.data.result;
      const latestMetrics: Metrics = {
        timestamp: new Date().toISOString(),
        throughput: parseFloat(data[0]?.value[1] || 0),
        consumerLag: 0,
        publishSuccess: 0,
        publishFailure: 0,
        dlqCount: 0,
        p95Latency: 0
      };

      setMetrics(prev => [...prev.slice(-20), latestMetrics]);
    } catch (error) {
      console.error('Error fetching metrics:', error);
    }
  };

  return (
    <div style={{ padding: '20px', backgroundColor: '#f5f5f5', minHeight: '100vh' }}>
      <Typography variant="h4" style={{ marginBottom: '30px', color: '#333' }}>
        Kafka Event Processing Dashboard
      </Typography>

      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(300px, 1fr))', gap: '20px', marginBottom: '30px' }}>
        <Card>
          <CardContent>
            <Typography variant="h6">Throughput</Typography>
            <Typography variant="h4">{metrics[metrics.length - 1]?.throughput.toFixed(0) || 0} msg/s</Typography>
          </CardContent>
        </Card>

        <Card>
          <CardContent>
            <Typography variant="h6">Consumer Lag</Typography>
            <Typography variant="h4">{metrics[metrics.length - 1]?.consumerLag || 0}</Typography>
          </CardContent>
        </Card>

        <Card>
          <CardContent>
            <Typography variant="h6">Errors</Typography>
            <Typography variant="h4" style={{ color: 'red' }}>{errorCount}</Typography>
          </CardContent>
        </Card>

        <Card>
          <CardContent>
            <Typography variant="h6">DLQ Count</Typography>
            <Typography variant="h4" style={{ color: 'orange' }}>{metrics[metrics.length - 1]?.dlqCount || 0}</Typography>
          </CardContent>
        </Card>
      </div>

      <ResponsiveContainer width="100%" height={400}>
        <LineChart data={metrics}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="timestamp" />
          <YAxis />
          <Tooltip />
          <Legend />
          <Line type="monotone" dataKey="throughput" stroke="#8884d8" name="Throughput (msg/s)" />
          <Line type="monotone" dataKey="p95Latency" stroke="#82ca9d" name="P95 Latency (ms)" />
        </LineChart>
      </ResponsiveContainer>

      <Card style={{ marginTop: '30px' }}>
        <CardContent>
          <Typography variant="h6">Recent Events</Typography>
          <div style={{ marginTop: '10px' }}>
            {recentEvents.length === 0 && <Typography>No recent events</Typography>}
          </div>
        </CardContent>
      </Card>
    </div>
  );
}

