# kafka-event-driven-demo

An event-driven microservice demo using **Apache Kafka** and **Spring Boot 3**, implementing a producer/consumer pattern for order processing events.

## Architecture

```
REST API → OrderController → OrderEventProducer → [Kafka Topic: orders-topic] → OrderEventConsumer → Processing
```

## Features
- Kafka producer publishing `OrderEvent` as JSON
- Kafka consumer with `@KafkaListener` and partition/offset logging
- REST endpoint to trigger order events
- Embedded Kafka for integration testing (no external broker needed for tests)
- Structured logging with SLF4J

## Tech Stack
- Java 17, Spring Boot 3.2, Spring Kafka
- Maven, JUnit 5, Embedded Kafka (tests)

## Prerequisites
- Apache Kafka running on `localhost:9092` (or update `application.properties`)

You can start Kafka locally with Docker:
```bash
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  apache/kafka:3.7.0
```

## Running

```bash
mvn spring-boot:run
```

Place an order:
```bash
curl -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-1","product":"Laptop","quantity":2,"totalAmount":2400.0}'
```

## Running Tests

```bash
mvn test
```

Integration tests use embedded Kafka — no external broker needed.
