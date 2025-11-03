package com.kafka.event.producer.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.orders.name}")
    private String ordersTopic;

    @Value("${kafka.topics.orders.partitions:6}")
    private int ordersPartitions;

    @Value("${kafka.topics.orders.replication-factor:3}")
    private short ordersReplication;

    @Value("${kafka.topics.payments.name}")
    private String paymentsTopic;

    @Value("${kafka.topics.payments.partitions:6}")
    private int paymentsPartitions;

    @Value("${kafka.topics.payments.replication-factor:3}")
    private short paymentsReplication;

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(ordersTopic)
                .partitions(ordersPartitions)
                .replicas(ordersReplication)
                .build();
    }

    @Bean
    public NewTopic paymentsTopic() {
        return TopicBuilder.name(paymentsTopic)
                .partitions(paymentsPartitions)
                .replicas(paymentsReplication)
                .build();
    }
}

