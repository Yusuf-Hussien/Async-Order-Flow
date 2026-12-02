package com.orderflow.order.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.contracts.OrderCreated;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderItem;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.domain.OutboxEvent;
import com.orderflow.order.dto.CreateOrderRequest;
import com.orderflow.order.dto.CreateOrderResponse;
import com.orderflow.order.dto.OrderResponse;
import com.orderflow.order.exception.OrderNotFoundException;
import com.orderflow.order.outbox.OutboxEventRepository;
import com.orderflow.order.repository.OrderRepository;
import com.orderflow.order.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Service
@Transactional
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private static final String TOPIC_ORDERS_CREATED = "orders.created";

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    // Metrics
    private final Counter ordersCreatedCounter;
    private final Counter ordersConfirmedCounter;
    private final Counter ordersRejectedCounter;

    // In-memory map of orderId -> Timer.Sample for end-to-end duration tracking
    private final ConcurrentHashMap<UUID, Timer.Sample> timerSamples = new ConcurrentHashMap<>();

    public OrderService(OrderRepository orderRepository,
                        OutboxEventRepository outboxEventRepository,
                        ProcessedEventRepository processedEventRepository,
                        ObjectMapper objectMapper,
                        MeterRegistry meterRegistry) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.processedEventRepository = processedEventRepository;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;

        this.ordersCreatedCounter = Counter.builder("orders_created_total")
                .description("Total number of orders created")
                .register(meterRegistry);

        this.ordersConfirmedCounter = Counter.builder("orders_completed_total")
                .tag("status", "CONFIRMED")
                .description("Total number of orders confirmed")
                .register(meterRegistry);

        this.ordersRejectedCounter = Counter.builder("orders_completed_total")
                .tag("status", "REJECTED")
                .description("Total number of orders rejected")
                .register(meterRegistry);
    }

    public CreateOrderResponse createOrder(CreateOrderRequest request, String idempotencyKey) {
        // Idempotency check
        if (idempotencyKey != null) {
            Optional<Order> existing = orderRepository.findByIdempotencyKey(idempotencyKey);
            if (existing.isPresent()) {
                Order order = existing.get();
                log.info("Returning existing order {} for idempotency key {}", order.getId(), idempotencyKey);
                return new CreateOrderResponse(order.getId(), order.getStatus().name(),
                        "Order already exists for the provided idempotency key.");
            }
        }

        // Service-layer duplicate productId check (belt-and-suspenders; also validated via @AssertTrue)
        validateNoDuplicateProductIds(request);

        // Build the Order entity
        Order order = new Order();
        order.setCustomerId(request.customerId());
        order.setStatus(OrderStatus.PENDING);
        order.setIdempotencyKey(idempotencyKey);

        List<OrderItem> items = request.items().stream().map(itemReq -> {
            OrderItem item = new OrderItem();
            item.setProductId(itemReq.productId());
            item.setQuantity(itemReq.quantity());
            item.setOrder(order);
            return item;
        }).collect(Collectors.toList());
        order.setItems(items);

        Order saved = orderRepository.save(order);

        // Write outbox event
        OrderCreated event = buildOrderCreatedEvent(saved);
        String payload = serializeEvent(event);

        OutboxEvent outboxEvent = new OutboxEvent();
        outboxEvent.setAggregateId(saved.getId().toString());
        outboxEvent.setTopic(TOPIC_ORDERS_CREATED);
        outboxEvent.setMessageKey(saved.getId().toString());
        outboxEvent.setEventType("OrderCreated");
        outboxEvent.setPayload(payload);
        outboxEventRepository.save(outboxEvent);

        // Metrics
        ordersCreatedCounter.increment();
        timerSamples.put(saved.getId(), Timer.start(meterRegistry));

        log.info("Order {} created for customer {}", saved.getId(), saved.getCustomerId());

        return new CreateOrderResponse(saved.getId(), saved.getStatus().name(),
                "Order accepted and is being processed.");
    }

    public void handleInventoryReserved(InventoryReserved event) {
        if (!processedEventRepository.tryInsert(event.eventId())) {
            log.info("Duplicate InventoryReserved event {}, skipping", event.eventId());
            return;
        }

        int updated = orderRepository.updateStatusIfPending(
                event.orderId(), OrderStatus.CONFIRMED, Instant.now());

        if (updated > 0) {
            log.info("Order {} CONFIRMED after inventory reserved (event {})",
                    event.orderId(), event.eventId());
            ordersConfirmedCounter.increment();
            stopTimer(event.orderId());
        } else {
            log.warn("Order {} was not in PENDING state when InventoryReserved arrived (event {})",
                    event.orderId(), event.eventId());
        }
    }

    public void handleInventoryRejected(InventoryRejected event) {
        if (!processedEventRepository.tryInsert(event.eventId())) {
            log.info("Duplicate InventoryRejected event {}, skipping", event.eventId());
            return;
        }

        int updated = orderRepository.updateStatusIfPending(
                event.orderId(), OrderStatus.REJECTED, event.reason(), Instant.now());

        if (updated > 0) {
            log.info("Order {} REJECTED: {} (event {})",
                    event.orderId(), event.reason(), event.eventId());
            ordersRejectedCounter.increment();
            stopTimer(event.orderId());
        } else {
            log.warn("Order {} was not in PENDING state when InventoryRejected arrived (event {})",
                    event.orderId(), event.eventId());
        }
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return toOrderResponse(order);
    }

    @Transactional(readOnly = true)
    public Page<OrderResponse> getOrders(OrderStatus status, Pageable pageable) {
        Page<Order> orders = (status != null)
                ? orderRepository.findByStatus(status, pageable)
                : orderRepository.findAll(pageable);
        return orders.map(this::toOrderResponse);
    }

    // ---- Private helpers ----

    private void validateNoDuplicateProductIds(CreateOrderRequest request) {
        if (request.items() == null) {
            return;
        }
        Set<String> seen = new HashSet<>();
        for (CreateOrderRequest.OrderItemRequest item : request.items()) {
            if (item.productId() != null && !seen.add(item.productId())) {
                throw new IllegalArgumentException(
                        "Duplicate productId in order: " + item.productId());
            }
        }
    }

    private OrderCreated buildOrderCreatedEvent(Order order) {
        List<OrderCreated.Item> contractItems = order.getItems().stream()
                .map(i -> new OrderCreated.Item(i.getProductId(), i.getQuantity()))
                .collect(Collectors.toList());

        return new OrderCreated(
                UUID.randomUUID(),
                "OrderCreated",
                1,
                Instant.now(),
                order.getId(),
                order.getCustomerId(),
                contractItems);
    }

    private String serializeEvent(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize event", e);
        }
    }

    private OrderResponse toOrderResponse(Order order) {
        List<OrderResponse.ItemResponse> items = order.getItems().stream()
                .map(i -> new OrderResponse.ItemResponse(i.getProductId(), i.getQuantity()))
                .collect(Collectors.toList());

        return new OrderResponse(
                order.getId(),
                order.getCustomerId(),
                order.getStatus().name(),
                order.getRejectionReason(),
                items,
                order.getCreatedAt(),
                order.getUpdatedAt());
    }

    private void stopTimer(UUID orderId) {
        Timer.Sample sample = timerSamples.remove(orderId);
        if (sample != null) {
            sample.stop(Timer.builder("order_processing_seconds")
                    .description("End-to-end order processing time")
                    .register(meterRegistry));
        }
    }
}
