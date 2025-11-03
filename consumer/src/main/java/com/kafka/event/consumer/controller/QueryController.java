package com.kafka.event.consumer.controller;

import com.kafka.event.consumer.model.EnrichedOrder;
import com.kafka.event.consumer.service.EnrichedOrderService;
import io.micrometer.core.annotation.Timed;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Slf4j
public class QueryController {

    private final EnrichedOrderService enrichedOrderService;
    private final Tracer tracer;

    @GetMapping("/{orderId}")
    @Timed(value = "consumer.query.order", description = "Time to query enriched order")
    public ResponseEntity<EnrichedOrder> getEnrichedOrder(@PathVariable String orderId) {
        Span span = tracer.spanBuilder("api.query.order").startSpan();
        
        try {
            EnrichedOrder order = enrichedOrderService.getEnrichedOrder(orderId);
            
            if (order == null) {
                log.warn("Order not found: orderId={}", orderId);
                return ResponseEntity.notFound().build();
            }
            
            log.debug("Retrieved enriched order: orderId={}", orderId);
            return ResponseEntity.ok(order);
        } catch (Exception e) {
            log.error("Error retrieving enriched order: orderId={}", orderId, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        } finally {
            span.end();
        }
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("OK");
    }
}

