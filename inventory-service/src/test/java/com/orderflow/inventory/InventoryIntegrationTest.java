package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.contracts.OrderCreated;
import com.orderflow.inventory.service.InventoryService;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(webEnvironment = WebEnvironment.NONE)
@Testcontainers
class InventoryIntegrationTest {

  @Container
  static PostgreSQLContainer<?> postgres =
      new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.3"))
          .withDatabaseName("inventorydb")
          .withUsername("inventoryuser")
          .withPassword("inventorypass");

  @Container
  static KafkaContainer kafka =
      new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.0"));

  @DynamicPropertySource
  static void overrideProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", postgres::getJdbcUrl);
    registry.add("spring.datasource.username", postgres::getUsername);
    registry.add("spring.datasource.password", postgres::getPassword);
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
  }

  @Autowired private InventoryService inventoryService;
  @Autowired private JdbcTemplate jdbcTemplate;

  // ── Helpers ───────────────────────────────────────────────────────────────

  private int currentStock(String productId) {
    Integer qty =
        jdbcTemplate.queryForObject(
            "SELECT available_quantity FROM inventory WHERE product_id = ?",
            Integer.class,
            productId);
    return qty == null ? -1 : qty;
  }

  private OrderCreated event(UUID orderId, String productId, int qty) {
    return new OrderCreated(
        UUID.randomUUID(),
        "OrderCreated",
        1,
        Instant.now(),
        orderId,
        "cust-integration",
        List.of(new OrderCreated.Item(productId, qty)));
  }

  // ── Tests ─────────────────────────────────────────────────────────────────

  @Test
  void reserveStock_sufficientQuantity_decrementsInventory() {
    int before = currentStock("p-100");
    UUID orderId = UUID.randomUUID();

    inventoryService.handle(event(orderId, "p-100", 2));

    int after = currentStock("p-100");
    assertThat(after).isEqualTo(before - 2);
  }

  @Test
  void reserveStock_insufficientQuantity_doesNotDecrementInventory() {
    int before = currentStock("p-200"); // seeded with 0
    UUID orderId = UUID.randomUUID();

    inventoryService.handle(event(orderId, "p-200", 5));

    int after = currentStock("p-200");
    assertThat(after).isEqualTo(before);
  }

  @Test
  void handle_duplicateOrderCreated_idempotent() {
    int before = currentStock("p-300");
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    OrderCreated e =
        new OrderCreated(
            eventId,
            "OrderCreated",
            1,
            Instant.now(),
            orderId,
            "cust-dup",
            List.of(new OrderCreated.Item("p-300", 1)));

    inventoryService.handle(e);
    inventoryService.handle(e); // duplicate

    int after = currentStock("p-300");
    // Stock should have been decremented only once
    assertThat(after).isEqualTo(before - 1);
  }
}
