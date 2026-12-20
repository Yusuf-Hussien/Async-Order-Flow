package com.orderflow.order.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.order.service.OrderService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final OrderService orderService;
    private final ObjectMapper objectMapper;

    public OrderEventConsumer(OrderService orderService, ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "inventory.reserved",
            groupId = "order-status-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consumeInventoryReserved(ConsumerRecord<String, String> record) throws Exception {
        InventoryReserved event = objectMapper.readValue(record.value(), InventoryReserved.class);
        log.info("Received InventoryReserved event {} for order {}", event.eventId(), event.orderId());
        orderService.handleInventoryReserved(event);
    }

    @KafkaListener(
            topics = "inventory.rejected",
            groupId = "order-status-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consumeInventoryRejected(ConsumerRecord<String, String> record) throws Exception {
        InventoryRejected event = objectMapper.readValue(record.value(), InventoryRejected.class);
        log.info("Received InventoryRejected event {} for order {}", event.eventId(), event.orderId());
        orderService.handleInventoryRejected(event);
    }
}
