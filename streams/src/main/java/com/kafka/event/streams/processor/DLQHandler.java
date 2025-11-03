package com.kafka.event.streams.processor;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@RequiredArgsConstructor
@Slf4j
public class DLQHandler implements DeserializationExceptionHandler {

    private final Tracer tracer;

    @Override
    public DeserializationHandlerResponse handle(
            ProcessorContext context,
            org.apache.kafka.streams.processor.ProcessorRecordContext recordContext,
            Exception exception
    ) {
        Span span = tracer.spanBuilder("streams.handle.dlq")
                .startSpan();
        
        try {
            log.error("Deserialization error occurred. Topic={}, partition={}, offset={}",
                    recordContext.topic(), recordContext.partition(), recordContext.offset(), exception);
            
            // Log for monitoring - actual DLQ forwarding will be handled by a separate processor
            return DeserializationHandlerResponse.CONTINUE;
        } catch (Exception e) {
            log.error("Failed to handle deserialization error", e);
            return DeserializationHandlerResponse.FAIL;
        } finally {
            span.end();
        }
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // Configuration if needed
    }
}

