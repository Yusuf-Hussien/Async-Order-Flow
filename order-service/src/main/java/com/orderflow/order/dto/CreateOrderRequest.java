package com.orderflow.order.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

public record CreateOrderRequest(
        @NotBlank String customerId,
        @NotNull @Size(min = 1, max = 50) List<@Valid OrderItemRequest> items) {

    public record OrderItemRequest(
            @NotBlank String productId,
            @Min(1) @Max(1000) int quantity) {}

    @AssertTrue(message = "items must not contain duplicate productIds")
    public boolean isNoDuplicateProductIds() {
        if (items == null) {
            return true;
        }
        long distinct = items.stream()
                .filter(i -> i.productId() != null)
                .map(OrderItemRequest::productId)
                .distinct()
                .count();
        return distinct == items.stream()
                .filter(i -> i.productId() != null)
                .count();
    }
}
