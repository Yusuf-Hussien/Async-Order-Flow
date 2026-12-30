# OrderFlow — Asynchronous Order Processing with Kafka

Event-driven e-commerce backend: three Spring Boot services communicating exclusively through Apache Kafka.

## Architecture

- **Order Service** (port 8081): REST API, accepts orders, publishes `OrderCreated`, consumes inventory results
- **Inventory Service** (port 8082): consumes `OrderCreated`, reserves stock atomically, publishes `InventoryReserved` or `InventoryRejected`
- **Notification Service** (port 8083): consumes inventory results, logs confirmations and rejections

All inter-service communication goes through Kafka. Services share only event contracts (Java records in `event-contracts`), never entities or databases.

## Quick Start

```bash
# 1. Copy environment config
cp infrastructure/.env.example infrastructure/.env

# 2. Build all modules
mvn clean package -DskipTests

# 3. Start everything
docker compose -f infrastructure/docker-compose.yml up --build

# 4. Place an order (stock available)
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-001" \
  -d '{"customerId":"c-1001","items":[{"productId":"p-100","quantity":2}]}'

# 5. Poll for final status
curl http://localhost:8081/api/v1/orders/{orderId}

# 6. Try a rejection (p-200 has 0 stock)
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-002" \
  -d '{"customerId":"c-1002","items":[{"productId":"p-200","quantity":1}]}'
```

## Infrastructure as code and LocalStack

The existing Compose stack remains the local runtime for the Spring services,
Kafka, and PostgreSQL. LocalStack runs as a separate sidecar and Terraform
manages the AWS-shaped networking, ECS, IAM, ECR, SSM, SNS, and CloudWatch resources.
LocalStack Community does not provide production MSK/RDS data planes, so local
Terraform uses the Kafka and PostgreSQL containers for those endpoints.

See [the LocalStack and Terraform guide](infrastructure/localstack/README.md)
for prerequisites, startup, plan/apply, and teardown commands. Production
resources are defined separately; applying them creates real AWS resources and
may incur charges.

## URLs

| Service | URL |
|---|---|
| Order Service API | http://localhost:8081/api/v1/orders |
| Swagger UI | http://localhost:8081/swagger-ui.html |
| Inventory debug | http://localhost:8082/api/v1/inventory/{productId} |
| Kafka UI | http://localhost:8080 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin/admin) |

## Seed Data

Flyway seeds these products on startup:

| Product | Stock |
|---|---|
| p-100 | 10 units |
| p-200 | 0 units (always rejects) |
| p-300 | 5 units |

## Run Tests

```bash
# Unit + integration tests (requires Docker for Testcontainers)
mvn verify

# Single service
mvn verify -pl order-service
```

## Project Structure

```
async-order-processing/
├── pom.xml                     (parent POM, pinned versions)
├── event-contracts/            (shared event records — no business logic)
├── order-service/              (REST API, outbox, Kafka consumer)
├── inventory-service/          (stock reservation, Kafka consumer)
├── notification-service/       (notification log, Kafka consumer)
├── infrastructure/
│   ├── docker-compose.yml
│   ├── .env.example
│   ├── localstack/             (LocalStack sidecar and local workflow)
│   ├── terraform/              (AWS infrastructure modules and environments)
│   └── monitoring/             (Prometheus, Grafana)
├── load-tests/                 (JMeter plans)
├── docs/adr/                   (Architecture Decision Records)
└── README.md
```

## Topics

| Topic | Producer | Consumers |
|---|---|---|
| `orders.created` | Order Service | Inventory Service |
| `inventory.reserved` | Inventory Service | Order Service, Notification Service |
| `inventory.rejected` | Inventory Service | Order Service, Notification Service |
| `*.dlq` | Error handler | (manual inspection) |

## Reliability Patterns

- **Transactional outbox**: order/inventory events are written to the database in the same transaction as the business change, then published to Kafka by a background poller
- **Idempotency**: every consumer records `eventId` in `processed_events` before acting; a duplicate delivery is a no-op
- **Atomic stock reservation**: a single `UPDATE ... WHERE available_quantity >= quantity` prevents overselling; items are locked in `productId` order to prevent deadlocks
- **Retries + DLQ**: transient errors retry 3× with exponential back-off (1s → 5s → 25s); permanent errors go straight to `<topic>.dlq`
