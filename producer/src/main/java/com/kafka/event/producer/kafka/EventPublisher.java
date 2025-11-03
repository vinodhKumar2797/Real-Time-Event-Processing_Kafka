package com.kafka.event.producer.kafka;

import com.kafka.event.producer.model.Order;
import com.kafka.event.producer.model.Payment;
import com.kafka.event.schema.OrderCreated;
import com.kafka.event.schema.PaymentAuthorized;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapSetter;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class EventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Tracer tracer;
    private final MeterRegistry meterRegistry;

    private Counter orderPublishSuccessCounter;
    private Counter orderPublishFailureCounter;
    private Counter paymentPublishSuccessCounter;
    private Counter paymentPublishFailureCounter;

    @PostConstruct
    public void initMetrics() {
        orderPublishSuccessCounter = Counter.builder("kafka.order.publish.success")
                .description("Number of successful order publishes")
                .register(meterRegistry);
        orderPublishFailureCounter = Counter.builder("kafka.order.publish.failure")
                .description("Number of failed order publishes")
                .register(meterRegistry);
        paymentPublishSuccessCounter = Counter.builder("kafka.payment.publish.success")
                .description("Number of successful payment publishes")
                .register(meterRegistry);
        paymentPublishFailureCounter = Counter.builder("kafka.payment.publish.failure")
                .description("Number of failed payment publishes")
                .register(meterRegistry);
    }

    @Retryable(
            retryFor = Exception.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public CompletableFuture<SendResult<String, Object>> publishOrder(Order order) {
        Span span = tracer.spanBuilder("publish.order.created")
                .startSpan();
        
        try {
            OrderCreated event = OrderCreated.newBuilder()
                    .setOrderId(order.getOrderId())
                    .setCustomerId(order.getCustomerId())
                    .setTotalAmount(order.getTotalAmount().doubleValue())
                    .setTimestamp(order.getTimestamp())
                    .build();

            ProducerRecord<String, Object> record = new ProducerRecord<>(
                    "orders.v1",
                    order.getOrderId(),
                    event
            );

            // Inject tracing context
            Context context = Context.current().with(span);
            tracer.getPropagators().getTextMapPropagator()
                    .inject(context, record.headers(), new TextMapSetter<org.apache.kafka.common.header.Headers>() {
                        @Override
                        public void set(org.apache.kafka.common.header.Headers headers, String key, String value) {
                            headers.add(key, value.getBytes());
                        }
                    });

            log.info("Publishing order event: orderId={}, customerId={}", order.getOrderId(), order.getCustomerId());
            
            CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);
            
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    orderPublishSuccessCounter.increment();
                    log.debug("Order published successfully: orderId={}, offset={}", 
                            order.getOrderId(), result.getRecordMetadata().offset());
                } else {
                    orderPublishFailureCounter.increment();
                    log.error("Failed to publish order: orderId={}", order.getOrderId(), ex);
                }
            });
            
            return future;
        } finally {
            span.end();
        }
    }

    @Retryable(
            retryFor = Exception.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public CompletableFuture<SendResult<String, Object>> publishPayment(Payment payment) {
        Span span = tracer.spanBuilder("publish.payment.authorized")
                .startSpan();
        
        try {
            PaymentAuthorized event = PaymentAuthorized.newBuilder()
                    .setPaymentId(payment.getPaymentId())
                    .setOrderId(payment.getOrderId())
                    .setAmount(payment.getAmount().doubleValue())
                    .setTransactionId(payment.getTransactionId())
                    .setTimestamp(payment.getTimestamp())
                    .build();

            ProducerRecord<String, Object> record = new ProducerRecord<>(
                    "payments.v1",
                    payment.getOrderId(), // Use orderId as key for joining
                    event
            );

            // Inject tracing context
            Context context = Context.current().with(span);
            tracer.getPropagators().getTextMapPropagator()
                    .inject(context, record.headers(), new TextMapSetter<org.apache.kafka.common.header.Headers>() {
                        @Override
                        public void set(org.apache.kafka.common.header.Headers headers, String key, String value) {
                            headers.add(key, value.getBytes());
                        }
                    });

            log.info("Publishing payment event: paymentId={}, orderId={}", payment.getPaymentId(), payment.getOrderId());
            
            CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);
            
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    paymentPublishSuccessCounter.increment();
                    log.debug("Payment published successfully: paymentId={}, offset={}", 
                            payment.getPaymentId(), result.getRecordMetadata().offset());
                } else {
                    paymentPublishFailureCounter.increment();
                    log.error("Failed to publish payment: paymentId={}", payment.getPaymentId(), ex);
                }
            });
            
            return future;
        } finally {
            span.end();
        }
    }
}

