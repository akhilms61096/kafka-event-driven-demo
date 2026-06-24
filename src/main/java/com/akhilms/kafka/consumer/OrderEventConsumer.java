package com.akhilms.kafka.consumer;

import com.akhilms.kafka.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    @KafkaListener(
            topics = "${kafka.topic.orders:orders-topic}",
            groupId = "${spring.kafka.consumer.group-id:order-consumer-group}"
    )
    public void consume(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Received order event [orderId={}, product={}, status={}, partition={}, offset={}]",
                event.getOrderId(), event.getProduct(), event.getStatus(), partition, offset);

        processOrder(event);
    }

    private void processOrder(OrderEvent event) {
        // Downstream processing logic — e.g. persist to DB, trigger fulfilment, update metrics
        log.info("Processing order [orderId={}, amount={}]", event.getOrderId(), event.getTotalAmount());
    }
}
