package com.orderflow.contracts;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record InventoryReserved(
    UUID eventId,
    String eventType,
    int eventVersion,
    Instant occurredAt,
    UUID orderId,
    String customerId,
    UUID reservationId,
    List<Item> items) {
  public record Item(String productId, int quantity) {}
}
