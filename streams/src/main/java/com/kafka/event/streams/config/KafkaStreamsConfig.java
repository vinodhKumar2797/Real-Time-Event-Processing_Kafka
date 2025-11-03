package com.kafka.event.streams.config;

import com.kafka.event.streams.processor.DLQHandler;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafkaStreams
@RequiredArgsConstructor
public class KafkaStreamsConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Value("${spring.kafka.properties.application.id}")
    private String applicationId;

    @Value("${spring.kafka.properties.processing.guarantee}")
    private String processingGuarantee;

    private final DLQHandler dlqHandler;

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public org.apache.kafka.streams.StreamsConfig kafkaStreamsConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        
        // Processing guarantees
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, processingGuarantee);
        
        // Exactly-once v2 settings
        props.put(StreamsConfig.PRODUCER_PREFIX + "transactional.id", applicationId + "-tx");
        props.put(StreamsConfig.PRODUCER_PREFIX + "enable.idempotence", true);
        props.put(StreamsConfig.PRODUCER_PREFIX + "acks", "all");
        props.put(StreamsConfig.PRODUCER_PREFIX + "retries", Integer.MAX_VALUE);
        props.put(StreamsConfig.PRODUCER_PREFIX + "max.in.flight.requests.per.connection", 5);
        
        // Consumer settings
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // Performance tuning
        props.put(StreamsConfig.PRODUCER_PREFIX + "compression.type", "snappy");
        props.put(StreamsConfig.PRODUCER_PREFIX + "batch.size", 32768);
        props.put(StreamsConfig.PRODUCER_PREFIX + "linger.ms", 10);
        
        // State store settings
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 10485760);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-state");
        
        // Schema Registry
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("security.protocol", "PLAINTEXT");
        
        // Replication settings
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);
        
        // Monitoring
        props.put(StreamsConfig.METRICS_RECORDING_LEVEL_CONFIG, "DEBUG");
        props.put(StreamsConfig.METRICS_SAMPLE_WINDOW_MS_CONFIG, 30000);
        
        return new org.apache.kafka.streams.StreamsConfig(props);
    }
}

