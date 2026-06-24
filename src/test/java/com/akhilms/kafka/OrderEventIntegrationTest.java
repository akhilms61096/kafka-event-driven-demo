package com.akhilms.kafka;

import com.akhilms.kafka.model.OrderEvent;
import com.akhilms.kafka.producer.OrderEventProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:9093", "port=9093"})
class OrderEventIntegrationTest {

    @Autowired
    private OrderEventProducer producer;

    private static final BlockingQueue<ConsumerRecord<String, OrderEvent>> records = new LinkedBlockingQueue<>();

    @KafkaListener(topics = "orders-topic", groupId = "test-group")
    public void listen(ConsumerRecord<String, OrderEvent> record) {
        records.add(record);
    }

    @Test
    void shouldPublishAndConsumeOrderEvent() throws InterruptedException {
        OrderEvent event = new OrderEvent("ORD-001", "CUST-42", "Laptop", 2, 2400.0);
        producer.publishOrderEvent(event);

        ConsumerRecord<String, OrderEvent> received = records.poll(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(received.value().getOrderId()).isEqualTo("ORD-001");
        assertThat(received.value().getProduct()).isEqualTo("Laptop");
    }
}
