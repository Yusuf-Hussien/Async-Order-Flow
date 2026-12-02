package com.orderflow.inventory.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.orderflow.contracts.OrderCreated;
import com.orderflow.inventory.domain.Inventory;
import com.orderflow.inventory.domain.OutboxEvent;
import com.orderflow.inventory.outbox.OutboxEventRepository;
import com.orderflow.inventory.repository.InventoryRepository;
import com.orderflow.inventory.repository.ProcessedEventRepository;
import com.orderflow.inventory.repository.ReservationRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

  @Mock private InventoryRepository inventoryRepository;
  @Mock private ReservationRepository reservationRepository;
  @Mock private OutboxEventRepository outboxEventRepository;
  @Mock private ProcessedEventRepository processedEventRepository;

  private SimpleMeterRegistry meterRegistry;
  private ObjectMapper objectMapper;
  private InventoryService inventoryService;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    inventoryService =
        new InventoryService(
            inventoryRepository,
            reservationRepository,
            outboxEventRepository,
            processedEventRepository,
            meterRegistry,
            objectMapper);
  }

  // ── Helpers ──────────────────────────────────────────────────────────────

  private OrderCreated orderCreated(UUID orderId, UUID eventId, List<OrderCreated.Item> items) {
    return new OrderCreated(eventId, "OrderCreated", 1, Instant.now(), orderId, "cust-1", items);
  }

  // ── Tests ─────────────────────────────────────────────────────────────────

  @Test
  void handle_sufficientStock_savesReservationAndReservedOutbox() {
    UUID orderId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    OrderCreated event =
        orderCreated(orderId, eventId, List.of(new OrderCreated.Item("prod-A", 2)));

    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(inventoryRepository.decrementIfAvailable("prod-A", 2)).thenReturn(1);
    when(reservationRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

    inventoryService.handle(event);

    verify(reservationRepository).save(any());

    ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
    verify(outboxEventRepository).save(captor.capture());
    assertThat(captor.getValue().getTopic()).isEqualTo("inventory.reserved");
  }

  @Test
  void handle_insufficientStock_savesRejectedOutbox() {
    UUID orderId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    OrderCreated event =
        orderCreated(orderId, eventId, List.of(new OrderCreated.Item("prod-B", 5)));

    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(inventoryRepository.decrementIfAvailable("prod-B", 5)).thenReturn(0);

    // findByProductIds is called when building the rejection outbox event
    Inventory inv = new Inventory();
    inv.setProductId("prod-B");
    inv.setAvailableQuantity(0);
    when(inventoryRepository.findByProductIds(List.of("prod-B"))).thenReturn(List.of(inv));

    inventoryService.handle(event);

    verify(reservationRepository, never()).save(any());

    ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
    verify(outboxEventRepository).save(captor.capture());
    assertThat(captor.getValue().getTopic()).isEqualTo("inventory.rejected");
  }

  @Test
  void handle_duplicateEvent_skips() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    OrderCreated event =
        orderCreated(orderId, eventId, List.of(new OrderCreated.Item("prod-A", 1)));

    when(processedEventRepository.tryInsert(eventId)).thenReturn(false);

    inventoryService.handle(event);

    verify(inventoryRepository, never()).decrementIfAvailable(any(), any(int.class));
    verify(reservationRepository, never()).save(any());
    verify(outboxEventRepository, never()).save(any());
  }

  @Test
  void handle_multiItem_sortsByProductIdForDeadlockPrevention() {
    UUID orderId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    // Items out of alphabetical order: prod-C, prod-A, prod-B
    OrderCreated event =
        orderCreated(
            orderId,
            eventId,
            List.of(
                new OrderCreated.Item("prod-C", 1),
                new OrderCreated.Item("prod-A", 1),
                new OrderCreated.Item("prod-B", 1)));

    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(inventoryRepository.decrementIfAvailable(any(), any(int.class))).thenReturn(1);
    when(reservationRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

    inventoryService.handle(event);

    InOrder inOrder = inOrder(inventoryRepository);
    inOrder.verify(inventoryRepository).decrementIfAvailable("prod-A", 1);
    inOrder.verify(inventoryRepository).decrementIfAvailable("prod-B", 1);
    inOrder.verify(inventoryRepository).decrementIfAvailable("prod-C", 1);
  }
}
