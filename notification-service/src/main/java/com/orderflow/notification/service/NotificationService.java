package com.orderflow.notification.service;

import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.notification.domain.Notification;
import com.orderflow.notification.domain.NotificationStatus;
import com.orderflow.notification.domain.NotificationType;
import com.orderflow.notification.repository.NotificationRepository;
import com.orderflow.notification.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationService {

  private final NotificationRepository notificationRepository;
  private final ProcessedEventRepository processedEventRepository;
  private final MeterRegistry meterRegistry;

  @Value("${notification.simulate-failure-rate:0.0}")
  private double simulateFailureRate;

  @Transactional
  public void handleConfirmation(InventoryReserved event) {
    if (!processedEventRepository.tryInsert(event.eventId())) {
      log.info("Duplicate confirmation event {}, skipping", event.eventId());
      return;
    }

    simulateFailureIfConfigured();

    var itemsSummary =
        event.items().stream()
            .map(i -> i.quantity() + " x " + i.productId())
            .collect(Collectors.joining(", "));
    var message =
        String.format(
            "Order %s confirmed; %s reserved for customer %s",
            event.orderId(), itemsSummary, event.customerId());

    log.info(message);

    var notification = new Notification();
    notification.setOrderId(event.orderId());
    notification.setEventId(event.eventId());
    notification.setType(NotificationType.CONFIRMATION);
    notification.setStatus(NotificationStatus.SENT);
    notification.setMessage(message);
    notificationRepository.save(notification);

    meterRegistry.counter("notifications_sent_total", "type", "CONFIRMATION").increment();
  }

  @Transactional
  public void handleRejection(InventoryRejected event) {
    if (!processedEventRepository.tryInsert(event.eventId())) {
      log.info("Duplicate rejection event {}, skipping", event.eventId());
      return;
    }

    simulateFailureIfConfigured();

    var message =
        String.format("Order %s rejected: %s", event.orderId(), event.reason());

    log.warn(message);

    var notification = new Notification();
    notification.setOrderId(event.orderId());
    notification.setEventId(event.eventId());
    notification.setType(NotificationType.REJECTION);
    notification.setStatus(NotificationStatus.SENT);
    notification.setMessage(message);
    notificationRepository.save(notification);

    meterRegistry.counter("notifications_sent_total", "type", "REJECTION").increment();
  }

  private void simulateFailureIfConfigured() {
    if (simulateFailureRate > 0.0 && Math.random() < simulateFailureRate) {
      meterRegistry.counter("notification_failures_total").increment();
      throw new RuntimeException(
          "Simulated notification failure (rate=" + simulateFailureRate + ")");
    }
  }
}
