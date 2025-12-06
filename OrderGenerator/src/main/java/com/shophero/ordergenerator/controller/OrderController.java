package com.shophero.ordergenerator.controller;

import com.shophero.avro.Order;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private static final String TOPIC = "orders";

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public OrderController(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody Order order)
            throws ExecutionException, InterruptedException {

        // Server-side timestamp override (if you want)
        Instant now = Instant.now();
        order.setOrderTs(now);

        // Simple default if currency missing
        if (order.getCurrency() == null) {
            order.setCurrency("USD");
        }

        String key = order.getOrderId().toString();

        SendResult<String, Order> result = kafkaTemplate.send(TOPIC, key, order).get();
        RecordMetadata metadata = result.getRecordMetadata();

        String msg = String.format(
                "Order %s sent to %s-%d@%d",
                order.getOrderId(),
                metadata.topic(),
                metadata.partition(),
                metadata.offset()
        );

        return ResponseEntity.accepted().body(msg);
    }
}
