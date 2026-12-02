package com.orderflow.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.contracts.InventoryRejected;
import com.orderflow.contracts.InventoryReserved;
import com.orderflow.notification.service.NotificationService;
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
class NotificationIntegrationTest {

  @Container
  static PostgreSQLContainer<?> postgres =
      new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.3"))
          .withDatabaseName("notificationdb")
          .withUsername("notificationuser")
          .withPassword("notificationpass");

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

  @Autowired private NotificationService notificationService;
  @Autowired private JdbcTemplate jdbcTemplate;

  // ── Helpers ───────────────────────────────────────────────────────────────

  private int countNotifications(UUID orderId) {
    Integer count =
        jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM notifications WHERE order_id = ?", Integer.class, orderId);
    return count == null ? 0 : count;
  }

  // ── Tests ─────────────────────────────────────────────────────────────────

  @Test
  void consumeInventoryReserved_savesConfirmation() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    InventoryReserved event =
        new InventoryReserved(
            eventId,
            "InventoryReserved",
            1,
            Instant.now(),
            orderId,
            "cust-notify",
            UUID.randomUUID(),
            List.of(new InventoryReserved.Item("prod-N", 1)));

    notificationService.handleConfirmation(event);

    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(() -> assertThat(countNotifications(orderId)).isEqualTo(1));

    String type =
        jdbcTemplate.queryForObject(
            "SELECT type FROM notifications WHERE order_id = ?", String.class, orderId);
    assertThat(type).isEqualTo("CONFIRMATION");
  }

  @Test
  void consumeInventoryRejected_savesRejection() {
    UUID eventId = UUID.randomUUID();
    UUID orderId = UUID.randomUUID();
    InventoryRejected event =
        new InventoryRejected(
            eventId,
            "InventoryRejected",
            1,
            Instant.now(),
            orderId,
            "cust-notify",
            "INSUFFICIENT_STOCK",
            List.of());

    notificationService.handleRejection(event);

    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(() -> assertThat(countNotifications(orderId)).isEqualTo(1));

    String type =
        jdbcTemplate.queryForObject(
            "SELECT type FROM notifications WHERE order_id = ?", String.class, orderId);
    assertThat(type).isEqualTo("REJECTION");
  }
}
