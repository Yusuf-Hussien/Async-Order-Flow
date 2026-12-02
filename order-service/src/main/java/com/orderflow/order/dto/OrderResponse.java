package com.orderflow.order.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderResponse(
        UUID orderId,
        String customerId,
        String status,
        String rejectionReason,
        List<ItemResponse> items,
        Instant createdAt,
        Instant updatedAt) {

    public record ItemResponse(String productId, int quantity) {}
}
