package com.orderflow.order.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.order.dto.CreateOrderRequest;
import com.orderflow.order.dto.CreateOrderResponse;
import com.orderflow.order.dto.OrderResponse;
import com.orderflow.order.exception.GlobalExceptionHandler;
import com.orderflow.order.exception.OrderNotFoundException;
import com.orderflow.order.service.OrderService;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(OrderController.class)
@Import(GlobalExceptionHandler.class)
class OrderControllerTest {

  @Autowired private MockMvc mockMvc;
  @Autowired private ObjectMapper objectMapper;
  @MockBean private OrderService orderService;

  // ── POST /api/v1/orders ─────────────────────────────────────────────────

  @Test
  void createOrder_validRequest_returns202WithLocationAndOrderId() throws Exception {
    UUID orderId = UUID.randomUUID();
    when(orderService.createOrder(any(CreateOrderRequest.class), isNull()))
        .thenReturn(new CreateOrderResponse(orderId, "PENDING", "Order accepted."));

    String body =
        """
        {
          "customerId": "cust-1",
          "items": [{"productId": "prod-A", "quantity": 3}]
        }
        """;

    mockMvc
        .perform(post("/api/v1/orders").contentType(MediaType.APPLICATION_JSON).content(body))
        .andExpect(status().isAccepted())
        .andExpect(header().exists("Location"))
        .andExpect(jsonPath("$.orderId").value(orderId.toString()));
  }

  @Test
  void createOrder_blankCustomerId_returns400WithProblemJson() throws Exception {
    String body =
        """
        {
          "customerId": "  ",
          "items": [{"productId": "prod-A", "quantity": 1}]
        }
        """;

    mockMvc
        .perform(post("/api/v1/orders").contentType(MediaType.APPLICATION_JSON).content(body))
        .andExpect(status().isBadRequest())
        .andExpect(content().contentTypeCompatibleWith("application/problem+json"));
  }

  @Test
  void createOrder_emptyItems_returns400() throws Exception {
    String body =
        """
        {
          "customerId": "cust-1",
          "items": []
        }
        """;

    mockMvc
        .perform(post("/api/v1/orders").contentType(MediaType.APPLICATION_JSON).content(body))
        .andExpect(status().isBadRequest());
  }

  // ── GET /api/v1/orders/{id} ─────────────────────────────────────────────

  @Test
  void getOrder_existingId_returns200WithOrderId() throws Exception {
    UUID orderId = UUID.randomUUID();
    OrderResponse resp =
        new OrderResponse(
            orderId,
            "cust-1",
            "PENDING",
            null,
            List.of(new OrderResponse.ItemResponse("prod-A", 2)),
            Instant.now(),
            Instant.now());
    when(orderService.getOrder(orderId)).thenReturn(resp);

    mockMvc
        .perform(get("/api/v1/orders/{id}", orderId))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.orderId").value(orderId.toString()));
  }

  @Test
  void getOrder_missingId_returns404() throws Exception {
    UUID unknownId = UUID.randomUUID();
    when(orderService.getOrder(unknownId)).thenThrow(new OrderNotFoundException(unknownId));

    mockMvc
        .perform(get("/api/v1/orders/{id}", unknownId))
        .andExpect(status().isNotFound());
  }
}
