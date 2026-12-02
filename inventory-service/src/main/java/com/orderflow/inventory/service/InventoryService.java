package com.orderflow.inventory.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.contracts.OrderCreated;
import com.orderflow.inventory.domain.Inventory;
import com.orderflow.inventory.domain.OutboxEvent;
import com.orderflow.inventory.domain.Reservation;
import com.orderflow.inventory.domain.ReservationItem;
import com.orderflow.inventory.domain.ReservationStatus;
import com.orderflow.inventory.exception.InsufficientStockException;
import com.orderflow.inventory.outbox.OutboxEventRepository;
import com.orderflow.inventory.repository.InventoryRepository;
import com.orderflow.inventory.repository.ProcessedEventRepository;
import com.orderflow.inventory.repository.ReservationRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
@RequiredArgsConstructor
public class InventoryService {

  private final InventoryRepository inventoryRepository;
  private final ReservationRepository reservationRepository;
  private final OutboxEventRepository outboxEventRepository;
  private final ProcessedEventRepository processedEventRepository;
  private final MeterRegistry meterRegistry;
  private final ObjectMapper objectMapper;

  /**
   * Main handler for an OrderCreated event.
   *
   * <p>Idempotency is guaranteed by inserting into {@code processed_events} at the start of this
   * outer transaction. The stock deduction happens in a NESTED transaction (savepoint): if stock is
   * insufficient the savepoint is rolled back, the outer transaction still commits with just the
   * idempotency marker and the rejection outbox record.
   */
  @Transactional
  public void handle(OrderCreated event) {
    if (!processedEventRepository.tryInsert(event.eventId())) {
      log.info("Duplicate event {}, skipping", event.eventId());
      return;
    }

    OutboxEvent outboxEvent;
    try {
      outboxEvent = reserveStock(event);
    } catch (InsufficientStockException e) {
      log.warn("Insufficient stock for order {}: {}", event.orderId(), e.getMessage());
      List<String> productIds =
          event.items().stream().map(OrderCreated.Item::productId).toList();
      List<Inventory> availabilities = inventoryRepository.findByProductIds(productIds);
      outboxEvent = buildRejectedOutboxEvent(event, availabilities);
      meterRegistry
          .counter("inventory_rejections_total", "reason", "INSUFFICIENT_STOCK")
          .increment();
    }

    outboxEventRepository.save(outboxEvent);
  }

  /**
   * Runs inside a NESTED transaction (savepoint). If any item is out of stock the savepoint rolls
   * back — undoing all decrements so far — but the outer transaction (idempotency marker + outbox
   * write) still commits.
   */
  @Transactional(propagation = Propagation.NESTED)
  public OutboxEvent reserveStock(OrderCreated event) {
    // Sort by productId to acquire row-locks in a deterministic order and prevent deadlocks.
    event.items().stream()
        .sorted(Comparator.comparing(OrderCreated.Item::productId))
        .forEach(
            item -> {
              int updated =
                  inventoryRepository.decrementIfAvailable(item.productId(), item.quantity());
              if (updated == 0) {
                throw new InsufficientStockException(item.productId(), item.quantity());
              }
            });

    Reservation reservation = new Reservation();
    reservation.setOrderId(event.orderId());
    reservation.setStatus(ReservationStatus.RESERVED);

    List<ReservationItem> reservationItems =
        event.items().stream()
            .map(
                i -> {
                  ReservationItem ri = new ReservationItem();
                  ri.setReservation(reservation);
                  ri.setProductId(i.productId());
                  ri.setQuantity(i.quantity());
                  return ri;
                })
            .toList();
    reservation.setItems(reservationItems);
    reservationRepository.save(reservation);

    return buildReservedOutboxEvent(event, reservation);
  }

  // ── Outbox builders ──────────────────────────────────────────────────────

  private OutboxEvent buildReservedOutboxEvent(OrderCreated event, Reservation reservation) {
    InventoryReserved inventoryReserved =
        new InventoryReserved(
            UUID.randomUUID(),
            "InventoryReserved",
            1,
            Instant.now(),
            event.orderId(),
            event.customerId(),
            reservation.getId(),
            event.items().stream()
                .map(i -> new InventoryReserved.Item(i.productId(), i.quantity()))
                .toList());

    OutboxEvent outbox = new OutboxEvent();
    outbox.setAggregateId(event.orderId().toString());
    outbox.setTopic("inventory.reserved");
    outbox.setMessageKey(event.orderId().toString());
    outbox.setEventType("InventoryReserved");
    outbox.setPayload(serialize(inventoryReserved));
    return outbox;
  }

  private OutboxEvent buildRejectedOutboxEvent(
      OrderCreated event, List<Inventory> availabilities) {
    Map<String, Integer> availMap =
        availabilities.stream()
            .collect(Collectors.toMap(Inventory::getProductId, Inventory::getAvailableQuantity));

    List<InventoryRejected.RejectedItem> rejectedItems =
        event.items().stream()
            .map(
                i ->
                    new InventoryRejected.RejectedItem(
                        i.productId(), i.quantity(), availMap.getOrDefault(i.productId(), 0)))
            .toList();

    InventoryRejected inventoryRejected =
        new InventoryRejected(
            UUID.randomUUID(),
            "InventoryRejected",
            1,
            Instant.now(),
            event.orderId(),
            event.customerId(),
            "INSUFFICIENT_STOCK",
            rejectedItems);

    OutboxEvent outbox = new OutboxEvent();
    outbox.setAggregateId(event.orderId().toString());
    outbox.setTopic("inventory.rejected");
    outbox.setMessageKey(event.orderId().toString());
    outbox.setEventType("InventoryRejected");
    outbox.setPayload(serialize(inventoryRejected));
    return outbox;
  }

  private String serialize(Object obj) {
    try {
      return objectMapper.writeValueAsString(obj);
    } catch (Exception e) {
      throw new RuntimeException("Serialization failed", e);
    }
  }
}
