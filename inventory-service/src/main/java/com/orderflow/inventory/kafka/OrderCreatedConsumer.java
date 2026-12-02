package com.orderflow.inventory.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.contracts.OrderCreated;
import com.orderflow.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class OrderCreatedConsumer {

  private final InventoryService inventoryService;
  private final ObjectMapper objectMapper;

  @KafkaListener(topics = "orders.created", groupId = "inventory-group")
  public void consume(ConsumerRecord<String, String> record) throws Exception {
    log.debug(
        "Received OrderCreated message: partition={}, offset={}, key={}",
        record.partition(),
        record.offset(),
        record.key());

    OrderCreated event = objectMapper.readValue(record.value(), OrderCreated.class);
    log.info(
        "Processing OrderCreated: eventId={}, orderId={}", event.eventId(), event.orderId());

    inventoryService.handle(event);
  }
}
