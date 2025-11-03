package com.kafka.event.producer.controller;

import com.kafka.event.producer.model.Order;
import com.kafka.event.producer.model.Payment;
import com.kafka.event.producer.kafka.EventPublisher;
import com.kafka.event.producer.service.OrderService;
import com.kafka.event.producer.service.PaymentService;
import io.micrometer.core.annotation.Timed;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;

@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
@Slf4j
public class EventController {

    private final EventPublisher eventPublisher;
    private final OrderService orderService;
    private final PaymentService paymentService;
    private final Tracer tracer;

    @PostMapping("/orders")
    @Timed(value = "producer.order.create", description = "Time to create order event")
    public ResponseEntity<Order> createOrder(@Valid @RequestBody Order order) {
        Span span = tracer.spanBuilder("api.create.order").startSpan();
        
        try {
            if (order.getTimestamp() == 0) {
                order.setTimestamp(Instant.now().toEpochMilli());
            }
            
            // Persist to database first (outbox pattern)
            Order savedOrder = orderService.saveOrder(order);
            
            // Publish event
            eventPublisher.publishOrder(savedOrder);
            
            log.info("Order created: orderId={}", savedOrder.getOrderId());
            return ResponseEntity.status(HttpStatus.CREATED).body(savedOrder);
        } finally {
            span.end();
        }
    }

    @PostMapping("/payments")
    @Timed(value = "producer.payment.create", description = "Time to create payment event")
    public ResponseEntity<Payment> authorizePayment(@Valid @RequestBody Payment payment) {
        Span span = tracer.spanBuilder("api.authorize.payment").startSpan();
        
        try {
            if (payment.getTimestamp() == 0) {
                payment.setTimestamp(Instant.now().toEpochMilli());
            }
            
            // Persist to database first (outbox pattern)
            Payment savedPayment = paymentService.savePayment(payment);
            
            // Publish event
            eventPublisher.publishPayment(savedPayment);
            
            log.info("Payment authorized: paymentId={}, orderId={}", savedPayment.getPaymentId(), savedPayment.getOrderId());
            return ResponseEntity.status(HttpStatus.CREATED).body(savedPayment);
        } finally {
            span.end();
        }
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("OK");
    }
}

