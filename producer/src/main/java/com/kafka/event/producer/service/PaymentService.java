package com.kafka.event.producer.service;

import com.kafka.event.producer.model.Payment;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final JdbcTemplate jdbcTemplate;

    @Transactional
    public Payment savePayment(Payment payment) {
        String sql = """
                INSERT INTO payments (id, order_id, amount, status, transaction_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE
                SET amount = EXCLUDED.amount,
                    status = EXCLUDED.status,
                    transaction_id = EXCLUDED.transaction_id,
                    updated_at = EXCLUDED.updated_at
                """;

        Timestamp now = Timestamp.from(Instant.now());
        
        jdbcTemplate.update(sql,
                payment.getPaymentId(),
                payment.getOrderId(),
                payment.getAmount(),
                payment.getStatus() != null ? payment.getStatus() : "AUTHORIZED",
                payment.getTransactionId(),
                now,
                now
        );

        log.debug("Payment saved to database: paymentId={}", payment.getPaymentId());
        return payment;
    }
}

