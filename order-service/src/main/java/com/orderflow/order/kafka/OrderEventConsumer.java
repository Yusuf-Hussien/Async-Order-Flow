package com.orderflow.order.kafka;

import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.order.service.OrderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final OrderService orderService;

    public OrderEventConsumer(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = "inventory.reserved",
            groupId = "order-status-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consumeInventoryReserved(InventoryReserved event) {
        log.info("Received InventoryReserved event {} for order {}", event.eventId(), event.orderId());
        orderService.handleInventoryReserved(event);
    }

    @KafkaListener(
            topics = "inventory.rejected",
            groupId = "order-status-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consumeInventoryRejected(InventoryRejected event) {
        log.info("Received InventoryRejected event {} for order {}", event.eventId(), event.orderId());
        orderService.handleInventoryRejected(event);
    }
}
