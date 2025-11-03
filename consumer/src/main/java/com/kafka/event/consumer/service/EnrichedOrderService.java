package com.kafka.event.consumer.service;

import com.kafka.event.consumer.model.EnrichedOrder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class EnrichedOrderService {

    private final JdbcTemplate jdbcTemplate;
    private final RedisTemplate<String, Object> redisTemplate;

    @Transactional
    public void saveEnrichedOrder(EnrichedOrder order) {
        String sql = """
                INSERT INTO orders_enriched (order_id, customer_id, total_amount, payment_status, order_status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (order_id) DO UPDATE
                SET customer_id = EXCLUDED.customer_id,
                    total_amount = EXCLUDED.total_amount,
                    payment_status = EXCLUDED.payment_status,
                    order_status = EXCLUDED.order_status,
                    updated_at = EXCLUDED.updated_at
                """;

        Timestamp now = Timestamp.from(Instant.now());
        
        jdbcTemplate.update(sql,
                order.getOrderId(),
                order.getCustomerId(),
                order.getTotalAmount(),
                order.getPaymentStatus(),
                order.getOrderStatus(),
                now,
                now
        );

        log.debug("Enriched order saved to database: orderId={}", order.getOrderId());
    }

    public void cacheEnrichedOrder(EnrichedOrder order) {
        try {
            String key = "enriched:order:" + order.getOrderId();
            redisTemplate.opsForValue().set(key, order);
            log.debug("Enriched order cached: orderId={}", order.getOrderId());
        } catch (Exception e) {
            log.warn("Failed to cache enriched order: orderId={}", order.getOrderId(), e);
        }
    }

    public EnrichedOrder getEnrichedOrder(String orderId) {
        // Try cache first
        try {
            String key = "enriched:order:" + orderId;
            Object cached = redisTemplate.opsForValue().get(key);
            if (cached != null) {
                log.debug("Cache hit for enriched order: orderId={}", orderId);
                return (EnrichedOrder) cached;
            }
        } catch (Exception e) {
            log.warn("Failed to get enriched order from cache: orderId={}", orderId, e);
        }

        // Fallback to database
        String sql = """
                SELECT order_id, customer_id, total_amount, payment_status, order_status, 
                       EXTRACT(EPOCH FROM created_at) * 1000 as timestamp
                FROM orders_enriched
                WHERE order_id = ?
                """;

        return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> 
                EnrichedOrder.builder()
                        .orderId(rs.getString("order_id"))
                        .customerId(rs.getString("customer_id"))
                        .totalAmount(rs.getBigDecimal("total_amount"))
                        .paymentStatus(rs.getString("payment_status"))
                        .orderStatus(rs.getString("order_status"))
                        .timestamp(rs.getLong("timestamp"))
                        .build(),
                orderId
        );
    }
}

