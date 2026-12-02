package com.orderflow.order.dto;

import java.util.UUID;

public record CreateOrderResponse(UUID orderId, String status, String message) {}
