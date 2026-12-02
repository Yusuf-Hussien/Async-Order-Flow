package com.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(webEnvironment = RANDOM_PORT)
@Testcontainers
class OrderIntegrationTest {

  @Container
  static PostgreSQLContainer<?> postgres =
      new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.3"))
          .withDatabaseName("orderdb")
          .withUsername("orderuser")
          .withPassword("orderpass");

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

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private JdbcTemplate jdbcTemplate;
  @Autowired private ObjectMapper objectMapper;

  // ── Helpers ─────────────────────────────────────────────────────────────

  private HttpHeaders jsonHeaders() {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    return headers;
  }

  private String validOrderBody() {
    return """
        {
          "customerId": "cust-integration",
          "items": [{"productId": "prod-X", "quantity": 1}]
        }
        """;
  }

  // ── Tests ────────────────────────────────────────────────────────────────

  /**
   * Place an order and verify it is saved as PENDING with an outbox record.
   * The Inventory Service is not running so we don't wait for CONFIRMED.
   */
  @Test
  void placeOrder_savedAsPendingAndOutboxRecordWritten() {
    HttpEntity<String> req = new HttpEntity<>(validOrderBody(), jsonHeaders());
    ResponseEntity<Map> resp =
        restTemplate.exchange("/api/v1/orders", HttpMethod.POST, req, Map.class);

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(resp.getBody()).containsKey("orderId");

    String orderId = resp.getBody().get("orderId").toString();

    // Outbox record must exist
    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () -> {
              Integer count =
                  jdbcTemplate.queryForObject(
                      "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND topic = 'orders.created'",
                      Integer.class,
                      orderId);
              assertThat(count).isGreaterThanOrEqualTo(1);
            });

    // Order status must be PENDING
    String status =
        jdbcTemplate.queryForObject(
            "SELECT status FROM orders WHERE id = ?::uuid", String.class, orderId);
    assertThat(status).isEqualTo("PENDING");
  }

  @Test
  void placeOrder_idempotencyKey_returnsSameOrder() {
    HttpHeaders headers = jsonHeaders();
    headers.set("Idempotency-Key", "idem-integration-001");
    HttpEntity<String> req = new HttpEntity<>(validOrderBody(), headers);

    ResponseEntity<Map> first =
        restTemplate.exchange("/api/v1/orders", HttpMethod.POST, req, Map.class);
    ResponseEntity<Map> second =
        restTemplate.exchange("/api/v1/orders", HttpMethod.POST, req, Map.class);

    assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(second.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(first.getBody().get("orderId"))
        .isEqualTo(second.getBody().get("orderId"));
  }

  @Test
  void placeOrder_invalidBody_returns400() {
    String badBody =
        """
        {
          "customerId": "",
          "items": []
        }
        """;
    HttpEntity<String> req = new HttpEntity<>(badBody, jsonHeaders());
    ResponseEntity<Map> resp =
        restTemplate.exchange("/api/v1/orders", HttpMethod.POST, req, Map.class);

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }
}
