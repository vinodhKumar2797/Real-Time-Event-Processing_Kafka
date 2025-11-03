package com.kafka.event.consumer.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EnrichedOrder {
    
    private String orderId;
    private String customerId;
    private BigDecimal totalAmount;
    private String paymentStatus;
    private String orderStatus;
    private long timestamp;
    
    public Instant getTimestampAsInstant() {
        return Instant.ofEpochMilli(timestamp);
    }
}

