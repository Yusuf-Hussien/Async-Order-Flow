package com.orderflow.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.notification.domain.Notification;
import com.orderflow.notification.domain.NotificationType;
import com.orderflow.notification.repository.NotificationRepository;
import com.orderflow.notification.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class NotificationServiceTest {

  @Mock private NotificationRepository notificationRepository;
  @Mock private ProcessedEventRepository processedEventRepository;

  private SimpleMeterRegistry meterRegistry;
  private NotificationService notificationService;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    notificationService =
        new NotificationService(notificationRepository, processedEventRepository, meterRegistry);
  }

  // ── Helpers ───────────────────────────────────────────────────────────────

  private InventoryReserved reservedEvent(UUID eventId, UUID orderId) {
    return new InventoryReserved(
        eventId,
        "InventoryReserved",
        1,
        Instant.now(),
        orderId,
        "cust-1",
        UUID.randomUUID(),
        List.of(new InventoryReserved.Item("prod-A", 2)));
  }

  private InventoryRejected rejectedEvent(UUID eventId, UUID orderId) {
    return new InventoryRejected(
        eventId,
        "InventoryRejected",
        1,
        Instant.now(),
        orderId,
        "cust-1",
        "INSUFFICIENT_STOCK",
        List.of());
  }

  // ── Tests ─────────────────────────────────────────────────────────────────

  @Test
  void handleConfirmation_savesNotificationAndLogs() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(notificationRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

    notificationService.handleConfirmation(reservedEvent(eventId, orderId));

    ArgumentCaptor<Notification> captor = ArgumentCaptor.forClass(Notification.class);
    verify(notificationRepository).save(captor.capture());
    Notification saved = captor.getValue();
    assertThat(saved.getOrderId()).isEqualTo(orderId);
    assertThat(saved.getEventId()).isEqualTo(eventId);
    assertThat(saved.getType()).isEqualTo(NotificationType.CONFIRMATION);
  }

  @Test
  void handleRejection_savesNotificationAndLogs() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(notificationRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

    notificationService.handleRejection(rejectedEvent(eventId, orderId));

    ArgumentCaptor<Notification> captor = ArgumentCaptor.forClass(Notification.class);
    verify(notificationRepository).save(captor.capture());
    Notification saved = captor.getValue();
    assertThat(saved.getOrderId()).isEqualTo(orderId);
    assertThat(saved.getType()).isEqualTo(NotificationType.REJECTION);
  }

  @Test
  void handleConfirmation_duplicateEvent_skips() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    when(processedEventRepository.tryInsert(eventId)).thenReturn(false);

    notificationService.handleConfirmation(reservedEvent(eventId, orderId));

    verify(notificationRepository, never()).save(any());
  }
}
