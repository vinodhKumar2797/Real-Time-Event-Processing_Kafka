package com.kafka.event.streams.topology;

import com.kafka.event.schema.OrderCreated;
import com.kafka.event.schema.OrdersEnriched;
import com.kafka.event.schema.PaymentAuthorized;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
@Slf4j
public class OrderEnrichmentTopology {

    @Value("${kafka.streams.topics.orders.name}")
    private String ordersTopic;

    @Value("${kafka.streams.topics.payments.name}")
    private String paymentsTopic;

    @Value("${kafka.streams.topics.enriched.name}")
    private String enrichedTopic;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    private final Tracer tracer;

    @Bean
    public KStream<String, OrdersEnriched> buildEnrichmentTopology(StreamsBuilder streamsBuilder) {
        // Configure Avro serdes
        Map<String, String> serdeConfig = new HashMap<>();
        serdeConfig.put("schema.registry.url", schemaRegistryUrl);

        SpecificAvroSerde<OrderCreated> orderSerde = new SpecificAvroSerde<>();
        orderSerde.configure(serdeConfig, false);

        SpecificAvroSerde<PaymentAuthorized> paymentSerde = new SpecificAvroSerde<>();
        paymentSerde.configure(serdeConfig, false);

        SpecificAvroSerde<OrdersEnriched> enrichedSerde = new SpecificAvroSerde<>();
        enrichedSerde.configure(serdeConfig, false);

        // Create KStreams for orders and payments
        KStream<String, OrderCreated> ordersStream = streamsBuilder.stream(
                ordersTopic,
                Consumed.with(Serdes.String(), orderSerde)
                        .withName("orders-source")
        );

        KStream<String, PaymentAuthorized> paymentsStream = streamsBuilder.stream(
                paymentsTopic,
                Consumed.with(Serdes.String(), paymentSerde)
                        .withName("payments-source")
        );

        // Convert to KTable for join purposes
        KTable<String, OrderCreated> ordersTable = ordersStream
                .peek((key, value) -> {
                    Span span = tracer.spanBuilder("streams.process.order")
                            .startSpan();
                    try {
                        log.debug("Processing order: orderId={}, customerId={}", value.getOrderId(), value.getCustomerId());
                    } finally {
                        span.end();
                    }
                })
                .groupByKey(Grouped.with(Serdes.String(), orderSerde))
                .reduce(
                        (aggValue, newValue) -> newValue, // Keep the latest value
                        Materialized.with(Serdes.String(), orderSerde)
                                .withName("orders-table")
                );

        KTable<String, PaymentAuthorized> paymentsTable = paymentsStream
                .peek((key, value) -> {
                    Span span = tracer.spanBuilder("streams.process.payment")
                            .startSpan();
                    try {
                        log.debug("Processing payment: paymentId={}, orderId={}", value.getPaymentId(), value.getOrderId());
                    } finally {
                        span.end();
                    }
                })
                .groupByKey(Grouped.with(Serdes.String(), paymentSerde))
                .reduce(
                        (aggValue, newValue) -> newValue, // Keep the latest value
                        Materialized.with(Serdes.String(), paymentSerde)
                                .withName("payments-table")
                );

        // Join orders and payments with a grace period
        KStream<String, OrdersEnriched> enrichedStream = ordersTable
                .leftJoin(
                        paymentsTable,
                        (order, payment) -> {
                            Span span = tracer.spanBuilder("streams.enrich.order")
                                    .startSpan();
                            try {
                                OrdersEnriched enriched = OrdersEnriched.newBuilder()
                                        .setOrderId(order.getOrderId())
                                        .setCustomerId(order.getCustomerId())
                                        .setTotalAmount(order.getTotalAmount())
                                        .setOrderStatus("PENDING")
                                        .setPaymentStatus(payment != null ? payment.getTransactionId() != null ? "AUTHORIZED" : "PENDING" : null)
                                        .setTimestamp(payment != null ? payment.getTimestamp() : order.getTimestamp())
                                        .build();

                                log.info("Enriched order: orderId={}, paymentStatus={}", enriched.getOrderId(), enriched.getPaymentStatus());
                                return enriched;
                            } catch (Exception e) {
                                log.error("Error enriching order: orderId={}", order != null ? order.getOrderId() : "unknown", e);
                                throw e;
                            } finally {
                                span.end();
                            }
                        },
                        Joined.with(
                                Serdes.String(),
                                orderSerde,
                                paymentSerde,
                                "orders-payments-join"
                        )
                )
                .toStream()
                .peek((key, value) -> log.debug("Enriched stream: orderId={}", value.getOrderId()));

        // Send to enriched topic
        enrichedStream.to(
                enrichedTopic,
                Produced.with(Serdes.String(), enrichedSerde)
                        .withName("enriched-sink")
        );

        return enrichedStream;
    }
}

