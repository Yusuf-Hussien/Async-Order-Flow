package com.orderflow.notification.kafka;

import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class InventoryResultConsumer {

  private final NotificationService notificationService;

  @KafkaListener(
      topics = "inventory.reserved",
      groupId = "notification-group",
      containerFactory = "kafkaListenerContainerFactory")
  public void consumeInventoryReserved(InventoryReserved event) {
    log.debug("Received InventoryReserved event: orderId={}, eventId={}", event.orderId(), event.eventId());
    notificationService.handleConfirmation(event);
  }

  @KafkaListener(
      topics = "inventory.rejected",
      groupId = "notification-group",
      containerFactory = "kafkaListenerContainerFactory")
  public void consumeInventoryRejected(InventoryRejected event) {
    log.debug("Received InventoryRejected event: orderId={}, eventId={}", event.orderId(), event.eventId());
    notificationService.handleRejection(event);
  }
}
