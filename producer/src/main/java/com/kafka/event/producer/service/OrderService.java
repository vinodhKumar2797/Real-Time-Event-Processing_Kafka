package com.kafka.event.producer.service;

import com.kafka.event.producer.model.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final JdbcTemplate jdbcTemplate;

    @Transactional
    public Order saveOrder(Order order) {
        String sql = """
                INSERT INTO orders (id, customer_id, total_amount, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE
                SET total_amount = EXCLUDED.total_amount,
                    status = EXCLUDED.status,
                    updated_at = EXCLUDED.updated_at
                """;

        Timestamp now = Timestamp.from(Instant.now());
        
        jdbcTemplate.update(sql,
                order.getOrderId(),
                order.getCustomerId(),
                order.getTotalAmount(),
                order.getStatus() != null ? order.getStatus() : "PENDING",
                now,
                now
        );

        log.debug("Order saved to database: orderId={}", order.getOrderId());
        return order;
    }
}

