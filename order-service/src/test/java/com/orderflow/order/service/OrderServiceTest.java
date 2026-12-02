package com.orderflow.order.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.dto.CreateOrderRequest;
import com.orderflow.order.dto.CreateOrderResponse;
import com.orderflow.order.dto.OrderResponse;
import com.orderflow.order.exception.OrderNotFoundException;
import com.orderflow.order.outbox.OutboxEventRepository;
import com.orderflow.order.repository.OrderRepository;
import com.orderflow.order.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

  @Mock private OrderRepository orderRepository;
  @Mock private OutboxEventRepository outboxEventRepository;
  @Mock private ProcessedEventRepository processedEventRepository;

  private SimpleMeterRegistry meterRegistry;
  private ObjectMapper objectMapper;
  private OrderService orderService;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    orderService =
        new OrderService(
            orderRepository,
            outboxEventRepository,
            processedEventRepository,
            objectMapper,
            meterRegistry);
  }

  // ── Helper to build a persisted Order ──────────────────────────────────

  private Order savedOrder(UUID id, String customerId, OrderStatus status) {
    Order order = new Order();
    order.setId(id);
    order.setCustomerId(customerId);
    order.setStatus(status);
    order.setCreatedAt(Instant.now());
    order.setUpdatedAt(Instant.now());
    order.setItems(List.of());
    return order;
  }

  // ── Tests ───────────────────────────────────────────────────────────────

  @Test
  void createOrder_savesOrderAsPendingAndReturns202() {
    UUID orderId = UUID.randomUUID();
    when(orderRepository.save(any(Order.class)))
        .thenAnswer(
            inv -> {
              Order o = inv.getArgument(0);
              o.setId(orderId);
              o.setCreatedAt(Instant.now());
              o.setUpdatedAt(Instant.now());
              return o;
            });

    CreateOrderRequest request =
        new CreateOrderRequest(
            "customer-1",
            List.of(new CreateOrderRequest.OrderItemRequest("prod-A", 2)));

    CreateOrderResponse response = orderService.createOrder(request, null);

    ArgumentCaptor<Order> captor = ArgumentCaptor.forClass(Order.class);
    verify(orderRepository).save(captor.capture());
    assertThat(captor.getValue().getStatus()).isEqualTo(OrderStatus.PENDING);
    assertThat(response.orderId()).isEqualTo(orderId);
    assertThat(response.status()).isEqualTo("PENDING");
  }

  @Test
  void createOrder_withDuplicateProductIds_throwsIllegalArgument() {
    CreateOrderRequest request =
        new CreateOrderRequest(
            "customer-1",
            List.of(
                new CreateOrderRequest.OrderItemRequest("prod-A", 1),
                new CreateOrderRequest.OrderItemRequest("prod-A", 2)));

    assertThatThrownBy(() -> orderService.createOrder(request, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("prod-A");
  }

  @Test
  void createOrder_withIdempotencyKey_duplicateReturnsSameOrder() {
    UUID existingId = UUID.randomUUID();
    Order existing = savedOrder(existingId, "customer-1", OrderStatus.PENDING);
    when(orderRepository.findByIdempotencyKey("idem-key-1")).thenReturn(Optional.of(existing));

    CreateOrderRequest request =
        new CreateOrderRequest(
            "customer-1",
            List.of(new CreateOrderRequest.OrderItemRequest("prod-A", 1)));

    CreateOrderResponse first = orderService.createOrder(request, "idem-key-1");
    CreateOrderResponse second = orderService.createOrder(request, "idem-key-1");

    assertThat(first.orderId()).isEqualTo(existingId);
    assertThat(second.orderId()).isEqualTo(existingId);
    // Repository.save must NOT have been called (idempotent path)
    verify(orderRepository, never()).save(any());
  }

  @Test
  void handleInventoryReserved_setsOrderConfirmed() {
    UUID orderId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID reservationId = UUID.randomUUID();

    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(orderRepository.updateStatusIfPending(eq(orderId), eq(OrderStatus.CONFIRMED), any(Instant.class)))
        .thenReturn(1);

    InventoryReserved event =
        new InventoryReserved(
            eventId,
            "InventoryReserved",
            1,
            Instant.now(),
            orderId,
            "customer-1",
            reservationId,
            List.of(new InventoryReserved.Item("prod-A", 2)));

    orderService.handleInventoryReserved(event);

    verify(orderRepository)
        .updateStatusIfPending(eq(orderId), eq(OrderStatus.CONFIRMED), any(Instant.class));
  }

  @Test
  void handleInventoryRejected_setsOrderRejected() {
    UUID orderId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();

    when(processedEventRepository.tryInsert(eventId)).thenReturn(true);
    when(orderRepository.updateStatusIfPending(
            eq(orderId), eq(OrderStatus.REJECTED), anyString(), any(Instant.class)))
        .thenReturn(1);

    InventoryRejected event =
        new InventoryRejected(
            eventId,
            "InventoryRejected",
            1,
            Instant.now(),
            orderId,
            "customer-1",
            "INSUFFICIENT_STOCK",
            List.of());

    orderService.handleInventoryRejected(event);

    verify(orderRepository)
        .updateStatusIfPending(
            eq(orderId), eq(OrderStatus.REJECTED), eq("INSUFFICIENT_STOCK"), any(Instant.class));
  }

  @Test
  void handleInventoryReserved_duplicateEvent_skips() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    UUID reservationId = UUID.randomUUID();

    when(processedEventRepository.tryInsert(eventId)).thenReturn(false);

    InventoryReserved event =
        new InventoryReserved(
            eventId,
            "InventoryReserved",
            1,
            Instant.now(),
            orderId,
            "customer-1",
            reservationId,
            List.of());

    orderService.handleInventoryReserved(event);

    verify(orderRepository, never()).updateStatusIfPending(any(), any(), any());
    verify(orderRepository, never()).updateStatusIfPending(any(), any(), any(), any());
  }

  @Test
  void getOrder_unknownId_throwsOrderNotFoundException() {
    UUID unknownId = UUID.randomUUID();
    when(orderRepository.findById(unknownId)).thenReturn(Optional.empty());

    assertThatThrownBy(() -> orderService.getOrder(unknownId))
        .isInstanceOf(OrderNotFoundException.class)
        .hasMessageContaining(unknownId.toString());
  }
}
