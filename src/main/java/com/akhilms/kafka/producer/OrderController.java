package com.akhilms.kafka.producer;

import com.akhilms.kafka.model.OrderEvent;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    private final OrderEventProducer producer;

    public OrderController(OrderEventProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<String> placeOrder(@RequestBody OrderEvent order) {
        if (order.getOrderId() == null || order.getOrderId().isBlank()) {
            order.setOrderId(UUID.randomUUID().toString());
        }
        producer.publishOrderEvent(order);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body("Order event published: " + order.getOrderId());
    }
}
