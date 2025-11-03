package com.kafka.event.consumer.kafka;

import com.kafka.event.consumer.model.EnrichedOrder;
import com.kafka.event.consumer.service.EnrichedOrderService;
import com.kafka.event.schema.OrdersEnriched;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@RequiredArgsConstructor
@Slf4j
public class EnrichedOrderConsumer {

    private final EnrichedOrderService enrichedOrderService;
    private final Tracer tracer;
    private final MeterRegistry meterRegistry;

    private Counter consumeSuccessCounter;
    private Counter consumeFailureCounter;
    private Counter dlqCounter;

    @PostConstruct
    public void initMetrics() {
        consumeSuccessCounter = Counter.builder("consumer.enriched.order.success")
                .description("Number of successfully consumed enriched orders")
                .register(meterRegistry);
        consumeFailureCounter = Counter.builder("consumer.enriched.order.failure")
                .description("Number of failed enriched order consumptions")
                .register(meterRegistry);
        dlqCounter = Counter.builder("consumer.dlq.count")
                .description("Number of messages sent to DLQ")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "${kafka.topics.enriched.name}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(@Payload OrdersEnriched event,
                       @Header(KafkaHeaders.RECEIVED_KEY) String key,
                       @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                       @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                       @Header(KafkaHeaders.OFFSET) long offset,
                       Acknowledgment acknowledgment) {
        
        Span span = tracer.spanBuilder("consumer.process.enriched.order")
                .startSpan();
        
        try {
            log.info("Consuming enriched order: orderId={}, offset={}, partition={}", 
                    event.getOrderId(), offset, partition);
            
            // Convert Avro to domain model
            EnrichedOrder enrichedOrder = EnrichedOrder.builder()
                    .orderId(event.getOrderId())
                    .customerId(event.getCustomerId())
                    .totalAmount(BigDecimal.valueOf(event.getTotalAmount()))
                    .paymentStatus(event.getPaymentStatus())
                    .orderStatus(event.getOrderStatus())
                    .timestamp(event.getTimestamp())
                    .build();
            
            // Materialize view
            enrichedOrderService.saveEnrichedOrder(enrichedOrder);
            
            // Cache the result
            enrichedOrderService.cacheEnrichedOrder(enrichedOrder);
            
            consumeSuccessCounter.increment();
            log.debug("Successfully consumed enriched order: orderId={}", event.getOrderId());
            
            // Manual acknowledgment
            acknowledgment.acknowledge();
            
        } catch (Exception e) {
            consumeFailureCounter.increment();
            log.error("Error consuming enriched order: orderId={}", event.getOrderId(), e);
            // Don't acknowledge on error - will be retried
        } finally {
            span.end();
        }
    }
}

