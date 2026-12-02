package com.orderflow.contracts;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record InventoryRejected(
    UUID eventId,
    String eventType,
    int eventVersion,
    Instant occurredAt,
    UUID orderId,
    String customerId,
    String reason,
    List<RejectedItem> items) {
  public record RejectedItem(
      String productId, int requestedQuantity, int availableQuantity) {}
}
