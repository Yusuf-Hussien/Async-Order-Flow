# OrderFlow — Complete Project Deep Dive

> A thorough reference for understanding every part of this codebase.  
> Written against the actual source files; no guessing.

---

## Table of Contents

1. [What the project is](#1-what-the-project-is)
2. [Repository layout](#2-repository-layout)
3. [Technology stack](#3-technology-stack)
4. [System design diagrams](#4-system-design-diagrams)
   - 4.1 [High-level architecture](#41-high-level-architecture)
   - 4.2 [Order lifecycle — state machine](#42-order-lifecycle--state-machine)
   - 4.3 [Happy path — sequence diagram](#43-happy-path--sequence-diagram)
   - 4.4 [Rejection path — sequence diagram](#44-rejection-path--sequence-diagram)
   - 4.5 [Transactional outbox flow](#45-transactional-outbox-flow)
   - 4.6 [Idempotent consumer flow](#46-idempotent-consumer-flow)
   - 4.7 [Docker Compose infrastructure](#47-docker-compose-infrastructure)
5. [The event-driven architecture](#5-the-event-driven-architecture)
   - 5.1 [The three topics and their consumer groups](#51-the-three-topics-and-their-consumer-groups)
   - 5.2 [Event envelope and the shared contracts module](#52-event-envelope-and-the-shared-contracts-module)
   - 5.3 [The full happy-path and rejection-path flows](#53-the-full-happy-path-and-rejection-path-flows)
6. [Order Service (port 8081)](#6-order-service-port-8081)
   - 6.1 [Package structure](#61-package-structure)
   - 6.2 [REST API](#62-rest-api)
   - 6.3 [Domain model and database schema](#63-domain-model-and-database-schema)
   - 6.4 [OrderService — the core logic](#64-orderservice--the-core-logic)
   - 6.5 [Kafka consumer](#65-kafka-consumer)
   - 6.6 [Kafka producer configuration](#66-kafka-producer-configuration)
   - 6.7 [Error handler and DLQ](#67-error-handler-and-dlq)
7. [Inventory Service (port 8082)](#7-inventory-service-port-8082)
   - 7.1 [Database schema](#71-database-schema)
   - 7.2 [InventoryService — atomic reservation](#72-inventoryservice--atomic-reservation)
   - 7.3 [Kafka consumer](#73-kafka-consumer)
8. [Notification Service (port 8083)](#8-notification-service-port-8083)
   - 8.1 [Database schema](#81-database-schema)
   - 8.2 [NotificationService](#82-notificationservice)
9. [Reliability patterns (applied across all services)](#9-reliability-patterns-applied-across-all-services)
   - 9.1 [Transactional outbox](#91-transactional-outbox)
   - 9.2 [Idempotency](#92-idempotency)
   - 9.3 [Atomic stock reservation](#93-atomic-stock-reservation)
   - 9.4 [Retries and dead letter queues](#94-retries-and-dead-letter-queues)
10. [Kafka configuration in depth](#10-kafka-configuration-in-depth)
11. [Observability — metrics, logs, dashboards](#11-observability--metrics-logs-dashboards)
12. [Infrastructure and Docker Compose](#12-infrastructure-and-docker-compose)
13. [Running the project locally](#13-running-the-project-locally)
14. [Testing strategy](#14-testing-strategy)
15. [CI pipeline](#15-ci-pipeline)
16. [Architecture decision records](#16-architecture-decision-records)
17. [Known limitations and roadmap](#17-known-limitations-and-roadmap)
18. [Quick-reference cheat-sheet](#18-quick-reference-cheat-sheet)

---

## 1. What the project is

OrderFlow is an event-driven e-commerce backend. A customer places an order through a REST API; from that point everything flows through Apache Kafka. Three Spring Boot services cooperate without ever calling each other over HTTP:

| Service | Responsibility |
|---|---|
| **Order Service** | Accepts orders, publishes them to Kafka, listens for inventory results, updates order status |
| **Inventory Service** | Listens for new orders, atomically reserves stock, publishes the outcome |
| **Notification Service** | Listens for inventory outcomes, logs a confirmation or rejection message |

The system is built with production-style practices: a transactional outbox, idempotent event handlers, database constraints that enforce correctness, retries with exponential back-off, dead letter queues, structured logging, Prometheus metrics, and integration tests that run against real Kafka and PostgreSQL inside Testcontainers.

---

## 2. Repository layout

```
OrderFlow/
├── pom.xml                          ← Maven multi-module parent (Java 21, Spring Boot 3.5.0)
├── event-contracts/                 ← Shared Kafka event records (no business logic)
│   └── src/main/java/com/orderflow/contracts/
│       ├── OrderCreated.java
│       ├── InventoryReserved.java
│       └── InventoryRejected.java
├── order-service/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/orderflow/order/
│       │   ├── OrderServiceApplication.java
│       │   ├── config/            ← KafkaConfig, KafkaTopicsConfig
│       │   ├── controller/        ← OrderController (REST)
│       │   ├── domain/            ← Order, OrderItem, OrderStatus, OutboxEvent
│       │   ├── dto/               ← CreateOrderRequest/Response, OrderResponse
│       │   ├── exception/         ← GlobalExceptionHandler, custom exceptions
│       │   ├── kafka/             ← OrderEventConsumer, ErrorHandlerConfig
│       │   ├── outbox/            ← OutboxPublisher, OutboxEventRepository
│       │   ├── repository/        ← OrderRepository, ProcessedEventRepository
│       │   └── service/           ← OrderService
│       ├── main/resources/
│       │   ├── application.yml
│       │   └── db/migration/V1__init.sql
│       └── test/
├── inventory-service/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/orderflow/inventory/
│       │   ├── config/            ← KafkaConfig, ErrorHandlerConfig
│       │   ├── controller/        ← InventoryController (debug only)
│       │   ├── domain/            ← Inventory, OutboxEvent, Reservation, ReservationItem, etc.
│       │   ├── exception/         ← InsufficientStockException
│       │   ├── kafka/             ← OrderCreatedConsumer
│       │   ├── outbox/            ← OutboxPublisher, OutboxEventRepository
│       │   ├── repository/        ← InventoryRepository, ProcessedEventRepository, ReservationRepository
│       │   └── service/           ← InventoryService
│       └── main/resources/
│           ├── application.yml
│           └── db/migration/
│               ├── V1__init.sql
│               └── V2__seed_inventory.sql
├── notification-service/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/orderflow/notification/
│       │   ├── config/            ← KafkaConfig, ErrorHandlerConfig
│       │   ├── domain/            ← Notification, NotificationStatus, NotificationType
│       │   ├── kafka/             ← InventoryEventConsumer
│       │   ├── repository/        ← NotificationRepository, ProcessedEventRepository
│       │   └── service/           ← NotificationService
│       └── main/resources/
│           ├── application.yml
│           └── db/migration/V1__init.sql
├── infrastructure/
│   ├── .env.example
│   ├── docker-compose.yml
│   └── monitoring/
│       ├── prometheus.yml
│       └── grafana/provisioning/
├── docs/adr/
│   ├── 001-kafka-over-http.md
│   └── 002-transactional-outbox.md
├── load-tests/
│   └── README.md
├── .github/workflows/ci.yml
└── README.md
```

The parent `pom.xml` defines four Maven modules: `event-contracts`, `order-service`, `inventory-service`, `notification-service`. All modules inherit Spring Boot 3.5.0, Testcontainers 1.20.4, Lombok, `spring-boot-starter-actuator`, and `spring-boot-starter-test`. The `event-contracts` module is a dependency of all three service modules; the services never depend on each other.

---

## 3. Technology stack

| Layer | Choice | Why |
|---|---|---|
| Language | Java 21 | LTS, records, modern syntax |
| Framework | Spring Boot 3.5.0 | Web, Validation, Data JPA, Actuator out of the box |
| Messaging | Apache Kafka (KRaft, no ZooKeeper) | High throughput, replay, per-key ordering |
| Database | PostgreSQL 16.3, one per service | Each service owns its data; no cross-service queries |
| Schema migrations | Flyway | Versioned SQL, `ddl-auto=validate` means Hibernate never changes schema |
| Serialization | Jackson JSON | Standard; type headers disabled so contracts are self-contained |
| API docs | springdoc-openapi 2.6.0 | Swagger UI at `/swagger-ui.html` |
| Testing | JUnit 5, Mockito, Testcontainers, Awaitility | Testcontainers spins up real Kafka and PostgreSQL for integration tests |
| Metrics | Micrometer + Prometheus + Grafana | Custom counters, timers, gauges; Kafka client lag auto-bound |
| Build | Maven multi-module | Single `mvn verify` builds and tests everything |
| Code style | Spotless with Google Java Format 1.22.0 | Enforced in the build |
| Containers | Multi-stage Dockerfiles, non-root user | Small JRE image, pinned tags |
| CI | GitHub Actions | Runs `mvn verify` on push and pull requests |

---

## 4. System design diagrams

> All diagrams are written in Mermaid and render natively on GitHub.

### 4.1 High-level architecture

Three services communicate only through Kafka. Each owns its own database. Dead-letter queues catch permanently-failed messages without blocking consumers.

```mermaid
graph TB
    Client(["👤 Client"])

    subgraph OS_BOX["Order Service · :8081"]
        OC["REST Controller"]
        OS_SVC["OrderService"]
        OP["OutboxPublisher ⏱ 500ms"]
        OK["OrderEventConsumer\norder-status-group"]
        ODB[("orders DB · :5433")]
    end

    subgraph KAFKA["Kafka Broker · :9092"]
        T1["📨 orders.created"]
        T2["📨 inventory.reserved"]
        T3["📨 inventory.rejected"]
        D1["☠ orders.created.dlq"]
        D2["☠ inventory.reserved.dlq"]
        D3["☠ inventory.rejected.dlq"]
    end

    subgraph IS_BOX["Inventory Service · :8082"]
        IC["OrderCreatedConsumer\ninventory-group"]
        IS_SVC["InventoryService\nNESTED tx"]
        IP["OutboxPublisher ⏱ 500ms"]
        IDB[("inventory DB · :5434")]
    end

    subgraph NS_BOX["Notification Service · :8083"]
        NC["InventoryResultConsumer\nnotification-group"]
        NS_SVC["NotificationService"]
        NDB[("notification DB · :5435")]
    end

    subgraph OBS["Observability"]
        PR["Prometheus · :9090"]
        GR["Grafana · :3000"]
        KU["Kafka UI · :8080"]
    end

    Client -->|"POST /api/v1/orders"| OC
    Client -->|"GET /api/v1/orders/id"| OC
    OC --> OS_SVC
    OS_SVC -->|"1 transaction"| ODB
    OP -->|"SKIP LOCKED"| ODB
    OP -->|produce| T1

    T1 -->|consume| IC
    IC --> IS_SVC
    IS_SVC -->|"savepoint"| IDB
    IP -->|poll| IDB
    IP -->|produce| T2
    IP -->|produce| T3

    T2 -->|consume| OK
    T3 -->|consume| OK
    OK -->|"UPDATE WHERE PENDING"| ODB

    T2 -->|consume| NC
    T3 -->|consume| NC
    NC --> NS_SVC
    NS_SVC --> NDB

    T1 -.->|"perm failure"| D1
    T2 -.->|"perm failure"| D2
    T3 -.->|"perm failure"| D3

    PR -.->|"scrape /actuator/prometheus"| OC
    PR -.->|scrape| IC
    PR -.->|scrape| NC
    GR --> PR
    KU -.->|inspect| T1
```

---

### 4.2 Order lifecycle — state machine

An order enters `PENDING` the moment it is accepted. Every status update is guarded by `WHERE status = 'PENDING'`, so a late or replayed event cannot overwrite a final state.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING : POST /api/v1/orders\nsaved + outbox written

    PENDING --> CONFIRMED : InventoryReserved received\nUPDATE WHERE status=PENDING
    PENDING --> REJECTED  : InventoryRejected received\nUPDATE WHERE status=PENDING

    CONFIRMED --> [*] : final — no further change
    REJECTED  --> [*] : final — no further change

    note right of CONFIRMED
        A duplicate event hits the WHERE
        clause, finds 0 rows, and exits
        safely without changing anything.
    end note
```

---

### 4.3 Happy path — sequence diagram

The client gets `202 Accepted` immediately and polls until the status is final. If Inventory Service is down, the order waits in Kafka and processes after restart.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant OS  as Order Service
    participant ODB as orders DB
    participant K   as Kafka
    participant IS  as Inventory Service
    participant IDB as inventory DB
    participant NS  as Notification Service

    Client->>+OS: POST /api/v1/orders
    OS->>ODB: BEGIN TX · INSERT orders(PENDING) · INSERT outbox(PENDING) · COMMIT
    OS-->>-Client: 202 Accepted · orderId · status=PENDING

    Note over OS,ODB: OutboxPublisher wakes every 500ms
    OS->>ODB: SELECT outbox PENDING FOR UPDATE SKIP LOCKED
    OS->>K: produce → orders.created  key=orderId
    OS->>ODB: UPDATE outbox SET status=PUBLISHED

    K->>+IS: consume orders.created  (inventory-group)
    IS->>IDB: BEGIN TX · INSERT processed_events · SAVEPOINT
    IS->>IDB: UPDATE inventory SET qty=qty-N WHERE qty>=N  (sorted by productId)
    IS->>IDB: INSERT reservations · INSERT outbox(InventoryReserved) · COMMIT
    IS->>K: produce → inventory.reserved
    deactivate IS

    par order-status-group
        K->>+OS: consume inventory.reserved
        OS->>ODB: INSERT processed_events · UPDATE orders SET status=CONFIRMED WHERE status=PENDING
        deactivate OS
    and notification-group
        K->>+NS: consume inventory.reserved
        NS->>NS: log "Order X confirmed; 2×p-100 for c-1001"
        NS->>NS: INSERT notifications(CONFIRMATION)
        deactivate NS
    end

    Client->>OS: GET /api/v1/orders/{orderId}
    OS-->>Client: 200 · status=CONFIRMED
```

---

### 4.4 Rejection path — sequence diagram

The savepoint rolls back partial stock decrements atomically. The outer transaction still commits the idempotency marker and the rejection outbox record.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant OS  as Order Service
    participant ODB as orders DB
    participant K   as Kafka
    participant IS  as Inventory Service
    participant IDB as inventory DB
    participant NS  as Notification Service

    Client->>+OS: POST /api/v1/orders  items=[{p-200, qty:1}]
    OS->>ODB: INSERT orders(PENDING) + outbox
    OS-->>-Client: 202 Accepted
    OS->>K: produce → orders.created

    K->>+IS: consume orders.created
    IS->>IDB: BEGIN TX · INSERT processed_events · SAVEPOINT
    IS->>IDB: UPDATE inventory WHERE qty>=1 → 0 rows  (p-200 stock=0)
    IS->>IDB: ROLLBACK TO SAVEPOINT  ← partial decrements undone
    IS->>IDB: INSERT outbox(InventoryRejected, INSUFFICIENT_STOCK) · COMMIT
    IS->>K: produce → inventory.rejected
    deactivate IS

    par order-status-group
        K->>OS: consume inventory.rejected
        OS->>ODB: UPDATE orders SET status=REJECTED WHERE status=PENDING
    and notification-group
        K->>NS: consume inventory.rejected
        NS->>NS: log "Order X rejected: INSUFFICIENT_STOCK"
        NS->>NS: INSERT notifications(REJECTION)
    end

    Client->>OS: GET /api/v1/orders/{orderId}
    OS-->>Client: 200 · status=REJECTED · reason=INSUFFICIENT_STOCK
```

---

### 4.5 Transactional outbox flow

The business change and the outbox row commit together. If the publisher crashes after sending but before marking `PUBLISHED`, the message is re-sent — safe because consumers are idempotent.

```mermaid
flowchart LR
    subgraph TX["One Database Transaction"]
        A["INSERT orders\nstatus=PENDING"] --> B["INSERT outbox_events\nstatus=PENDING\npayload=JSON"]
    end

    B --> C{"Commit\nsucceeds?"}
    C -->|yes| D["OutboxPublisher\npoll every 500ms\nFOR UPDATE SKIP LOCKED"]
    C -->|no| E["Both rows rolled back\nNo orphaned event ✓"]

    D --> F["kafkaTemplate.send()\ntopic · key · payload"]
    F --> G{"Kafka ack?"}
    G -->|success| H["UPDATE outbox\nSET status=PUBLISHED"]
    G -->|failure| I["Leave PENDING\nRetry next 500ms cycle"]
```

---

### 4.6 Idempotent consumer flow

`ON CONFLICT DO NOTHING` on `processed_events` turns a duplicate delivery into a safe no-op. The marker and the business change commit in the same transaction so they cannot get out of sync.

```mermaid
flowchart TD
    A["Message arrives\neventId = X"] --> B["BEGIN TRANSACTION"]
    B --> C["INSERT processed_events\nON CONFLICT DO NOTHING"]
    C --> D{"Rows inserted?"}

    D -->|"0 — duplicate"| E["Log · return early\nCommit empty TX\nOffset committed ✓"]
    D -->|"1 — first time"| F["Apply business logic"]
    F --> G["Write outbox event\nif publishing needed"]
    G --> H["COMMIT marker + change\nOffset committed ✓"]
```

---

### 4.7 Docker Compose infrastructure

All app services wait for `condition: service_healthy` on Kafka and their database before starting.

```mermaid
graph TB
    subgraph NET["orderflow-network (bridge)"]
        KF["kafka\napache/kafka:3.8.0\nKRaft · no ZooKeeper · :9092"]
        KU["kafka-ui\nprovectuslabs/kafka-ui:v0.7.2 · :8080"]

        ODB["order-db\npostgres:16.3 · :5433"]
        IDB["inventory-db\npostgres:16.3 · :5434"]
        NDB["notification-db\npostgres:16.3 · :5435"]

        OS["order-service\ntemurin:21-jre-alpine · :8081"]
        IS["inventory-service\ntemurin:21-jre-alpine · :8082"]
        NS["notification-service\ntemurin:21-jre-alpine · :8083"]

        PR["prometheus\nprom/prometheus:v2.54.0 · :9090"]
        GR["grafana\ngrafana/grafana:11.2.0 · :3000"]
    end

    OS -->|"depends_on healthy"| KF
    OS -->|"depends_on healthy"| ODB
    IS -->|"depends_on healthy"| KF
    IS -->|"depends_on healthy"| IDB
    NS -->|"depends_on healthy"| KF
    NS -->|"depends_on healthy"| NDB
    KU -->|"depends_on healthy"| KF
    GR --> PR
    PR -.->|"scrape :8081"| OS
    PR -.->|"scrape :8082"| IS
    PR -.->|"scrape :8083"| NS
```

---

## 5. The event-driven architecture

### 5.1 The three topics and their consumer groups

```
┌──────────────────┐   orders.created     ┌──────────────────────┐
│                  │ ──────────────────►  │                      │
│  Order Service   │                      │  Inventory Service   │
│  (producer)      │  inventory.reserved  │  (producer)          │
│                  │ ◄─────────────────── │                      │
│  order-status-   │                      └──────────────────────┘
│  group           │  inventory.rejected         │
│                  │ ◄───────────────────────────┘
└──────────────────┘
                                               │  inventory.reserved
                                               │  inventory.rejected
                                               ▼
                                   ┌──────────────────────┐
                                   │  Notification Service│
                                   │  notification-group  │
                                   └──────────────────────┘
```

| Topic | Key | Producer | Consumer group(s) |
|---|---|---|---|
| `orders.created` | `orderId` | Order Service | `inventory-group` (Inventory Service) |
| `inventory.reserved` | `orderId` | Inventory Service | `order-status-group` (Order Service), `notification-group` (Notification Service) |
| `inventory.rejected` | `orderId` | Inventory Service | `order-status-group` (Order Service), `notification-group` (Notification Service) |

**Why `orderId` is the message key.** Kafka routes all records with the same key to the same partition, so all events for a single order arrive in the order they were written. Different orders fan out across partitions.

**Why two consumer groups on the result topics.** Each group gets every message independently. Order Service needs to update status, and Notification Service needs to log the outcome — both need every result. Instances of the same service share one group so each message is handled once per service.

**Dead letter queues.** Each topic has a matching `.dlq` topic (`orders.created.dlq`, `inventory.reserved.dlq`, `inventory.rejected.dlq`). The error handler routes permanently-failed records there.

**Local topic configuration:** 3 partitions, replication factor 1 (single-broker dev setup), 7-day retention, auto-create enabled.

### 5.2 Event envelope and the shared contracts module

All three event types are Java `record`s in `event-contracts/src/main/java/com/orderflow/contracts/`. Every record is annotated `@JsonIgnoreProperties(ignoreUnknown = true)` so a consumer tolerates extra fields added in future versions.

**Common header fields (present in every event):**

| Field | Type | Purpose |
|---|---|---|
| `eventId` | `UUID` | Unique per event; used as the idempotency key |
| `eventType` | `String` | `"OrderCreated"`, `"InventoryReserved"`, `"InventoryRejected"` |
| `eventVersion` | `int` | Schema version, starts at 1 |
| `occurredAt` | `Instant` | ISO-8601 UTC timestamp |
| `orderId` | `UUID` | Business identifier, also the Kafka message key |

**OrderCreated** (sent by Order Service to `orders.created`):
```json
{
  "eventId": "6f1c2d9e-...",
  "eventType": "OrderCreated",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:00Z",
  "orderId": "b3a0c4f2-...",
  "customerId": "c-1001",
  "items": [{ "productId": "p-100", "quantity": 2 }]
}
```

**InventoryReserved** (sent by Inventory Service to `inventory.reserved`):
```json
{
  "eventId": "0a9d7e44-...",
  "eventType": "InventoryReserved",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:01Z",
  "orderId": "b3a0c4f2-...",
  "customerId": "c-1001",
  "reservationId": "d41b6a90-...",
  "items": [{ "productId": "p-100", "quantity": 2 }]
}
```

**InventoryRejected** (sent by Inventory Service to `inventory.rejected`):
```json
{
  "eventId": "e2b8c1a7-...",
  "eventType": "InventoryRejected",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:01Z",
  "orderId": "c7d2e9f1-...",
  "customerId": "c-1002",
  "reason": "INSUFFICIENT_STOCK",
  "items": [{ "productId": "p-200", "requestedQuantity": 1, "availableQuantity": 0 }]
}
```

`customerId` is duplicated in result events deliberately so Notification Service never needs to query Order Service.

### 5.3 The full happy-path and rejection-path flows

**Happy path (stock available):**

```
Client → POST /api/v1/orders
  │
  ▼
Order Service
  1. Validate request (Bean Validation)
  2. Check idempotency key (if supplied)
  3. Save Order (status=PENDING) + OutboxEvent in one DB transaction
  4. Return 202 Accepted with orderId
  5. OutboxPublisher (every 500ms): reads PENDING outbox rows,
     sends to Kafka topic "orders.created", marks row PUBLISHED
  │
  ▼  (Kafka: orders.created)
Inventory Service
  6. OrderCreatedConsumer receives message
  7. InventoryService.handle():
     a. INSERT into processed_events (idempotency guard)
     b. NESTED transaction: UPDATE inventory WHERE qty >= requested (per item, sorted by productId)
     c. If all succeed: save Reservation, write OutboxEvent(InventoryReserved)
  8. OutboxPublisher sends to "inventory.reserved"
  │
  ├──► (Kafka: inventory.reserved) ──► Order Service (order-status-group)
  │       9. OrderEventConsumer receives InventoryReserved
  │       10. OrderService.handleInventoryReserved():
  │           a. INSERT into processed_events
  │           b. UPDATE orders SET status='CONFIRMED' WHERE status='PENDING'
  │
  └──► (Kafka: inventory.reserved) ──► Notification Service (notification-group)
          11. NotificationService.handleConfirmation():
              a. INSERT into processed_events
              b. Log: "Order X confirmed; 2 x p-100 reserved for customer c-1001"
              c. Save Notification(type=CONFIRMATION, status=SENT)

Client → GET /api/v1/orders/{orderId}  → returns status=CONFIRMED
```

**Rejection path (insufficient stock):**

Steps 1–5 are identical. Then:

```
Inventory Service
  6–7a. Same as above (idempotency check)
  7b. NESTED transaction: UPDATE returns 0 rows → InsufficientStockException → savepoint rollback
  7c. Outer transaction writes OutboxEvent(InventoryRejected) with available quantities
  8. OutboxPublisher sends to "inventory.rejected"
  │
  ├──► Order Service: UPDATE orders SET status='REJECTED', rejection_reason='INSUFFICIENT_STOCK'
  └──► Notification Service: logs "Order X rejected: INSUFFICIENT_STOCK"

Client → GET /api/v1/orders/{orderId}  → returns status=REJECTED
```

**A final status (`CONFIRMED` or `REJECTED`) never changes again.** The SQL update is guarded by `WHERE status = 'PENDING'`, so a late or replayed event is a no-op.

---

## 6. Order Service (port 8081)

### 6.1 Package structure

```
com.orderflow.order
├── OrderServiceApplication.java       ← @SpringBootApplication, enables scheduling
├── config/
│   ├── KafkaConfig.java               ← Producer + consumer factories, container factory
│   └── KafkaTopicsConfig.java         ← @Bean TopicBuilder declarations
├── controller/
│   └── OrderController.java           ← REST endpoints
├── domain/
│   ├── Order.java                     ← JPA entity
│   ├── OrderItem.java                 ← JPA entity
│   ├── OrderStatus.java               ← Enum: PENDING, CONFIRMED, REJECTED
│   └── OutboxEvent.java               ← JPA entity
├── dto/
│   ├── CreateOrderRequest.java        ← Input validation record
│   ├── CreateOrderResponse.java       ← 202 response record
│   └── OrderResponse.java             ← GET response record
├── exception/
│   ├── GlobalExceptionHandler.java    ← @RestControllerAdvice, RFC 7807 errors
│   ├── IdempotencyConflictException.java
│   └── OrderNotFoundException.java
├── kafka/
│   ├── OrderEventConsumer.java        ← @KafkaListener for inventory results
│   └── ErrorHandlerConfig.java        ← Wires retry back-off and DLQ recoverer
├── outbox/
│   ├── OutboxEventRepository.java     ← Spring Data JPA + custom query
│   └── OutboxPublisher.java           ← @Scheduled(fixedDelay=500) polling publisher
├── repository/
│   ├── OrderRepository.java           ← JPA + custom update queries
│   └── ProcessedEventRepository.java  ← INSERT ... ON CONFLICT DO NOTHING
└── service/
    └── OrderService.java              ← All business logic
```

### 6.2 REST API

**Base path:** `/api/v1/orders`

| Method | Path | Request | Response | Notes |
|---|---|---|---|---|
| `POST` | `/api/v1/orders` | JSON body + optional `Idempotency-Key` header | `202 Accepted`, `Location` header, body with `orderId` and `status=PENDING` | Validates body with Bean Validation; writes order + outbox in one transaction |
| `GET` | `/api/v1/orders/{orderId}` | UUID path variable | `200` with full order detail, or `404` | Read-only transaction |
| `GET` | `/api/v1/orders?status=&page=&size=` | Query params | `200` with a page of orders | `size` is clamped to max 100 |

**Request body for POST:**
```json
{
  "customerId": "c-1001",
  "items": [
    { "productId": "p-100", "quantity": 2 }
  ]
}
```

**Validation rules (Bean Validation on `CreateOrderRequest`):**
- `customerId`: not blank
- `items`: 1–50 entries, not null
- Each item — `productId`: not blank; `quantity`: 1–1000
- No duplicate `productId` values in one order (also enforced in `OrderService.validateNoDuplicateProductIds`)

**Error format** (RFC 7807 `application/problem+json`):
```json
{
  "type": "https://orderflow.local/problems/validation-error",
  "title": "Validation failed",
  "status": 400,
  "detail": "items[0].quantity must be between 1 and 1000",
  "instance": "/api/v1/orders"
}
```

HTTP status mapping: 400 for validation, 404 for unknown order, 409 for idempotency conflict, 500 for unexpected errors (no stack trace in the body).

**Idempotency-Key header.** If the same key is submitted twice, the second call returns the original order's `orderId` and status without creating a second order. The key is stored as a unique column in the `orders` table.

**Swagger UI:** `http://localhost:8081/swagger-ui.html`

### 6.3 Domain model and database schema

**`Order` entity (`orders` table):**

```sql
CREATE TABLE orders (
    id               UUID PRIMARY KEY,
    customer_id      VARCHAR(255) NOT NULL,
    status           VARCHAR(20)  NOT NULL,         -- PENDING | CONFIRMED | REJECTED
    rejection_reason VARCHAR(255),
    idempotency_key  VARCHAR(255) UNIQUE,
    version          BIGINT NOT NULL DEFAULT 0,     -- JPA @Version for optimistic locking
    created_at       TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at       TIMESTAMP WITH TIME ZONE NOT NULL
);
```

The `@Version` field enables JPA optimistic locking — if two transactions try to update the same order simultaneously, the second one gets an `OptimisticLockException`.

**`OrderItem` entity (`order_items` table):**
```sql
CREATE TABLE order_items (
    id         UUID PRIMARY KEY,
    order_id   UUID NOT NULL REFERENCES orders(id),
    product_id VARCHAR(255) NOT NULL,
    quantity   INT NOT NULL CHECK (quantity > 0)   -- DB enforces no zero/negative quantities
);
```

**`OutboxEvent` entity (`outbox_events` table):**
```sql
CREATE TABLE outbox_events (
    id           UUID PRIMARY KEY,
    aggregate_id VARCHAR(255),          -- orderId as string
    topic        VARCHAR(255),          -- "orders.created"
    message_key  VARCHAR(255),          -- orderId (Kafka partition key)
    event_type   VARCHAR(100),          -- "OrderCreated"
    payload      TEXT,                  -- full JSON of the event
    status       VARCHAR(20) NOT NULL DEFAULT 'PENDING',  -- PENDING | PUBLISHED
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE
);
CREATE INDEX idx_outbox_pending ON outbox_events(created_at) WHERE status = 'PENDING';
```

The partial index on `status = 'PENDING'` makes the outbox publisher's polling query fast.

**`processed_events` table:**
```sql
CREATE TABLE processed_events (
    event_id     VARCHAR(255) PRIMARY KEY,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

**Indexes:** `idx_orders_status_created ON orders(status, created_at)` for the `GET /orders?status=` query.

### 6.4 OrderService — the core logic

`OrderService` is a `@Service @Transactional` bean. The key methods:

**`createOrder(request, idempotencyKey)`:**
1. If `idempotencyKey` is set, check `orderRepository.findByIdempotencyKey()` — return existing order if found.
2. Validate no duplicate `productId` values.
3. Build an `Order` entity with status `PENDING` and its `OrderItem` children.
4. Save `Order` (cascade saves `OrderItem`).
5. Build an `OrderCreated` event record and serialize it to JSON.
6. Save an `OutboxEvent` with `topic="orders.created"`, `messageKey=orderId`.
7. Increment `orders_created_total` counter. Start a `Timer.Sample` keyed by `orderId` to measure end-to-end processing time.
8. Return `202 Accepted`.

**`handleInventoryReserved(event)`:**
1. `processedEventRepository.tryInsert(event.eventId())` — skip if already processed.
2. `orderRepository.updateStatusIfPending(orderId, CONFIRMED, now())` — only updates if status is still `PENDING`.
3. Increment `orders_completed_total{status=CONFIRMED}`, stop the `Timer.Sample`.

**`handleInventoryRejected(event)`:**
1. Same idempotency check.
2. `orderRepository.updateStatusIfPending(orderId, REJECTED, reason, now())`.
3. Increment `orders_completed_total{status=REJECTED}`, stop the timer.

**In-memory timer tracking:** `ConcurrentHashMap<UUID, Timer.Sample> timerSamples` maps each `orderId` to its start time. When the order reaches a final status, `stopTimer()` records the duration in the `order_processing_seconds` Micrometer timer. This map is in-memory, so it resets on restart — it is a monitoring convenience, not a correctness mechanism.

### 6.5 Kafka consumer

`OrderEventConsumer` holds two `@KafkaListener` methods:

```java
@KafkaListener(topics = "inventory.reserved", groupId = "order-status-group")
public void consumeInventoryReserved(InventoryReserved event) { ... }

@KafkaListener(topics = "inventory.rejected", groupId = "order-status-group")
public void consumeInventoryRejected(InventoryRejected event) { ... }
```

Both log the event and delegate to `OrderService`. The container factory is `kafkaListenerContainerFactory` from `KafkaConfig`, which runs with 3 concurrent threads (one per partition) and `AckMode.RECORD` (commit offset after each record).

### 6.6 Kafka producer configuration

From `KafkaConfig`:

| Setting | Value | Reason |
|---|---|---|
| `acks` | `all` | Wait for all in-sync replicas to confirm before the send is considered successful |
| `enable.idempotence` | `true` | The broker drops duplicate records caused by producer retries |
| `delivery.timeout.ms` | `30000` | A stuck send fails in 30 seconds instead of hanging indefinitely |
| Key serializer | `StringSerializer` | Message key is the `orderId` string |
| Value serializer | `JsonSerializer` | Payload is already JSON (from the outbox); type headers are disabled |

Consumer settings:
- `enable.auto.commit=false` — Spring commits offsets after the listener returns successfully
- `auto.offset.reset=earliest` — a new consumer group reads from the beginning
- `ErrorHandlingDeserializer` wraps `JsonDeserializer` — a malformed JSON payload becomes a handled `DeserializationException` (non-retryable, goes to DLQ) instead of blocking the partition

### 6.7 Error handler and DLQ

`ErrorHandlerConfig` wires a `DefaultErrorHandler` into the container factory after the factory bean is created (`@Autowired` post-configure):

```java
var recoverer = new DeadLetterPublishingRecoverer(template,
    (record, ex) -> new TopicPartition(record.topic() + ".dlq", record.partition()));

var backOff = new ExponentialBackOffWithMaxRetries(3);
backOff.setInitialInterval(1_000L);   // 1 second
backOff.setMultiplier(5.0);           // → 1s, 5s, 25s
backOff.setMaxInterval(30_000L);

var handler = new DefaultErrorHandler(recoverer, backOff);
handler.addNotRetryableExceptions(
    IllegalArgumentException.class,
    DeserializationException.class);
```

- **Transient errors** (DB briefly down, lock conflict): retried up to 3 times with 1 s → 5 s → 25 s back-off.
- **Permanent errors** (`IllegalArgumentException`, `DeserializationException`): no retries, immediately routed to `<topic>.dlq`.
- Offsets are committed only after success or after the DLQ write, so no message is silently lost.
- The DLQ record keeps the same partition as the original, and the recoverer adds headers with the original topic, partition, offset, exception class, and message.

---

## 7. Inventory Service (port 8082)

### 7.1 Database schema

**`inventory` table:**
```sql
CREATE TABLE inventory (
    product_id         VARCHAR(255) PRIMARY KEY,
    available_quantity INT NOT NULL CHECK (available_quantity >= 0),
    updated_at         TIMESTAMP WITH TIME ZONE
);
```
The `CHECK (available_quantity >= 0)` constraint makes overselling impossible at the database level even if the application logic has a bug.

**Seed data (from `V2__seed_inventory.sql`):**

| `product_id` | `available_quantity` |
|---|---|
| `p-100` | 10 |
| `p-200` | 0 (always rejects) |
| `p-300` | 5 |

**`reservations` table:**
```sql
CREATE TABLE reservations (
    id         UUID PRIMARY KEY,
    order_id   UUID UNIQUE NOT NULL,   -- one reservation per order
    status     VARCHAR(20) NOT NULL,   -- RESERVED | RELEASED
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

**`reservation_items` table:**
```sql
CREATE TABLE reservation_items (
    id             UUID PRIMARY KEY,
    reservation_id UUID NOT NULL REFERENCES reservations(id),
    product_id     VARCHAR(255) NOT NULL,
    quantity       INT NOT NULL
);
```

**`outbox_events` and `processed_events`:** same shape as in Order Service.

### 7.2 InventoryService — atomic reservation

This is the most critical piece of logic in the system.

**`handle(OrderCreated event)` — outer `@Transactional`:**
1. `processedEventRepository.tryInsert(event.eventId())` — if false, duplicate; return early.
2. Call `reserveStock(event)` — a `@Transactional(propagation = NESTED)` method.
3. If `reserveStock` throws `InsufficientStockException`: the NESTED transaction (savepoint) rolls back, undoing any partial decrements. The outer transaction continues.
4. Build the rejection `OutboxEvent`, save it, increment the `inventory_rejections_total` counter.
5. Outer transaction commits: idempotency marker + outbox record.

**`reserveStock(OrderCreated event)` — `NESTED` transaction (savepoint):**
1. Sort items by `productId` — this is the deadlock-prevention measure. When two concurrent orders compete for the same products, they always lock rows in the same order, so no circular wait can form.
2. For each item:
   ```sql
   UPDATE inventory
   SET available_quantity = available_quantity - :quantity, updated_at = now()
   WHERE product_id = :productId AND available_quantity >= :quantity;
   ```
   If the affected row count is 0: throw `InsufficientStockException`. The savepoint rolls back, undoing all previous decrements in this call.
3. Create a `Reservation` and `ReservationItem` records, save them.
4. Build and return the `OutboxEvent` for `InventoryReserved`.

**Why NESTED and not REQUIRES_NEW?** `NESTED` uses a savepoint in the same database connection and transaction. Rolling back the savepoint only undoes the stock decrements; the outer transaction keeps its idempotency marker and can still write the rejection outbox record. `REQUIRES_NEW` would require a second connection from the pool.

**The `reservations.order_id UNIQUE` constraint** is a secondary safety net: even if a bug bypasses the idempotency check, a second reservation for the same order will fail at the database constraint level.

### 7.3 Kafka consumer

`OrderCreatedConsumer` receives a raw `ConsumerRecord<String, String>` and deserializes it manually with `ObjectMapper`:

```java
@KafkaListener(topics = "orders.created", groupId = "inventory-group")
public void consume(ConsumerRecord<String, String> record) throws Exception {
    OrderCreated event = objectMapper.readValue(record.value(), OrderCreated.class);
    inventoryService.handle(event);
}
```

This raw approach gives full control over deserialization errors and logging.

---

## 8. Notification Service (port 8083)

### 8.1 Database schema

```sql
CREATE TABLE notifications (
    id         UUID PRIMARY KEY,
    order_id   UUID NOT NULL,
    event_id   UUID UNIQUE NOT NULL,   -- doubles as idempotency key
    type       VARCHAR(20) NOT NULL,   -- CONFIRMATION | REJECTION
    status     VARCHAR(20) NOT NULL,   -- PENDING | SENT | FAILED
    message    TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE processed_events (
    event_id     VARCHAR(255) PRIMARY KEY,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

### 8.2 NotificationService

`NotificationService` has two methods, both `@Transactional`:

**`handleConfirmation(InventoryReserved event)`:**
1. Idempotency check (`processedEventRepository.tryInsert`).
2. Call `simulateFailureIfConfigured()` — if `notification.simulate-failure-rate > 0.0` (set via `NOTIFICATION_FAILURE_RATE` env var), randomly throws `RuntimeException`. This triggers retry/DLQ behavior for testing.
3. Build a human-readable message: `"Order X confirmed; 2 x p-100 reserved for customer c-1001"`.
4. Log at INFO level, save a `Notification` record, increment `notifications_sent_total{type=CONFIRMATION}`.

**`handleRejection(InventoryRejected event)`:**
Same flow with `type=REJECTION`, log at WARN level, message: `"Order X rejected: INSUFFICIENT_STOCK"`.

**Failure simulation** is configured by `NOTIFICATION_FAILURE_RATE` in `docker-compose.yml` (default `0.0`). Set to e.g. `0.3` to cause 30% of notifications to fail and exercise the retry/DLQ path.

---

## 9. Reliability patterns (applied across all services)

### 9.1 Transactional outbox

**Problem:** Saving to the database and publishing to Kafka are two separate systems. If the app commits the order and then crashes before publishing to Kafka, the order is stuck — the inventory never hears about it.

**Solution (ADR 002):** Every service writes both its business change and an `outbox_events` row in the same database transaction. A background scheduler polls and publishes.

```
In one DB transaction:
  WRITE: orders (status=PENDING)   ← business change
  WRITE: outbox_events (PENDING)   ← publish intent

Separately, every 500ms:
  SELECT * FROM outbox_events WHERE status = 'PENDING'
  ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED;
  → kafkaTemplate.send(topic, key, payload).get(5, TimeUnit.SECONDS)
  → UPDATE outbox_events SET status = 'PUBLISHED', published_at = now()
```

`FOR UPDATE SKIP LOCKED` means concurrent publisher instances don't process the same row (safe for horizontal scaling).

If the publisher sends the message but crashes before marking the row `PUBLISHED`, the row is sent again on the next cycle. Consumers handle this via idempotency — it is safe to receive the same event twice.

**Publisher code** (`OutboxPublisher`): runs as `@Scheduled(fixedDelay = 500)` with `@Transactional`. Logs at DEBUG, leaves a row as `PENDING` on send failure (will retry on the next cycle).

### 9.2 Idempotency

**Problem:** Kafka delivers each message *at least once*. A service can receive the same `eventId` twice — after a restart, after a rebalance, or because the outbox republished.

**Solution:** Every consumer begins by trying to insert into `processed_events`:

```sql
INSERT INTO processed_events (event_id, processed_at)
VALUES (?, now())
ON CONFLICT (event_id) DO NOTHING;
```

If 0 rows are inserted, the event was already processed — return immediately. If 1 row is inserted, proceed with the business logic. The insert and the business change are in the same transaction, so they commit or fail together.

The primary key on `processed_events` also protects against two threads processing the same event at the exact same moment — the second insert will violate the PK and be treated as a duplicate.

**Additional idempotency guards:**
- `reservations.order_id UNIQUE` — cannot create two reservations for the same order
- `UPDATE orders WHERE status = 'PENDING'` — a final status cannot be overwritten
- `Idempotency-Key` header on the HTTP POST — client-side retry deduplication

### 9.3 Atomic stock reservation

**Problem:** Two concurrent orders for the last unit of `p-100` could both read `available_quantity = 1`, both decide "enough stock", and both succeed — overselling.

**Solution:** A single conditional `UPDATE` per item. The affected-row count is the decision:

```sql
UPDATE inventory
SET available_quantity = available_quantity - :quantity, updated_at = now()
WHERE product_id = :productId
  AND available_quantity >= :quantity;
-- 1 row updated = reserved
-- 0 rows updated = not enough stock
```

This is atomic at the database level. No read-then-write race condition is possible.

**Deadlock prevention:** Items are always processed in `productId` alphabetical order. If orders A and B both want `p-100` and `p-300`, they will both try to lock `p-100` first, then `p-300`. Without the ordering, A could lock `p-100` while B locks `p-300`, causing a circular wait.

**Database-level safety net:** `CHECK (available_quantity >= 0)` on the `inventory` table means even a buggy code path cannot produce a negative quantity.

### 9.4 Retries and dead letter queues

Failure types handled differently:

| Type | Examples | Handling |
|---|---|---|
| Transient | DB briefly down, timeout, lock conflict | Retry 3× with exponential back-off (1 s → 5 s → 25 s) |
| Permanent | Malformed JSON, `IllegalArgumentException`, unsupported event version | No retries; immediately to the `.dlq` topic |
| Retries exhausted | Transient error that never clears | Routed to `.dlq` after the third attempt |

The DLQ record preserves the original Kafka partition and adds diagnostic headers. A `NOTIFICATION_FAILURE_RATE` env var on Notification Service can artificially trigger transient failures to test this path.

---

## 10. Kafka configuration in depth

All three services configure Kafka the same way (each has its own `KafkaConfig.java`):

**Producer:**
- `acks=all` — durability: all in-sync replicas must confirm
- `enable.idempotence=true` — broker-side deduplication for producer retries
- `delivery.timeout.ms=30000` — bounded failure window
- Type info headers disabled (`ADD_TYPE_INFO_HEADERS=false`) — consumers use their own type mapping, not Spring's type headers

**Consumer:**
- `enable.auto.commit=false` — manual offset management (Spring commits after listener success)
- `AckMode.RECORD` — commit after each record, not each batch
- `auto.offset.reset=earliest` — new groups start from the beginning
- `ErrorHandlingDeserializer` wrapping `JsonDeserializer` — deserialization failures are caught and treated as non-retryable errors rather than crashing the consumer thread
- Trusted packages limited to `com.orderflow.contracts`
- Type headers disabled; each listener knows the expected type from its topic

**Container factory:** `ConcurrentKafkaListenerContainerFactory` with `concurrency=3` (one thread per partition).

---

## 11. Observability — metrics, logs, dashboards

### Metrics (Micrometer → Prometheus → Grafana)

Custom metrics registered in service code:

| Metric | Type | Service | Description |
|---|---|---|---|
| `orders_created_total` | Counter | Order | Incoming order workload |
| `orders_completed_total{status=CONFIRMED}` | Counter | Order | Successfully confirmed orders |
| `orders_completed_total{status=REJECTED}` | Counter | Order | Rejected orders |
| `order_processing_seconds` | Timer | Order | End-to-end time from PENDING to final status (p50, p95, p99) |
| `inventory_rejections_total{reason=INSUFFICIENT_STOCK}` | Counter | Inventory | Business-level stock failures |
| `notifications_sent_total{type=CONFIRMATION}` | Counter | Notification | Sent confirmation notifications |
| `notifications_sent_total{type=REJECTION}` | Counter | Notification | Sent rejection notifications |
| `notification_failures_total` | Counter | Notification | Simulated/actual failures |

Auto-bound from Kafka client and Micrometer:
- `kafka_consumer_fetch_manager_records_lag_max` — consumer lag per group
- JVM memory, GC, thread count
- HikariCP pool usage

**Prometheus** scrapes `/actuator/prometheus` on each service. Config in `infrastructure/monitoring/prometheus.yml`.

**Grafana** (port 3000, admin/admin) is provisioned at startup with a dashboard from `infrastructure/monitoring/grafana/provisioning/`.

### Structured logs

All three services emit JSON-structured log lines:
```json
{"time":"2026-12-01 19:45:00","level":"INFO","service":"order-service","logger":"o.o.order.service.OrderService","message":"Order b3a0c4f2 created for customer c-1001"}
```

Every log line about an order includes `orderId`; every event log includes `eventId`. This makes it possible to trace one order across all three services with a single search.

### Actuator endpoints

Exposed on all services: `health`, `info`, `prometheus`, `metrics`. Health shows full details (`show-details: always`), which Docker Compose and Kubernetes use for health checks.

---

## 12. Infrastructure and Docker Compose

**All containers:**

| Container | Image | Port | Purpose |
|---|---|---|---|
| `kafka` | `apache/kafka:3.8.0` | 9092 | Kafka broker (KRaft mode, no ZooKeeper) |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | 8080 | Browse topics, messages, consumer groups, DLQs |
| `order-db` | `postgres:16.3` | 5433→5432 | Orders database |
| `inventory-db` | `postgres:16.3` | 5434→5432 | Inventory database |
| `notification-db` | `postgres:16.3` | 5435→5432 | Notification history database |
| `prometheus` | `prom/prometheus:v2.54.0` | 9090 | Metrics scraper |
| `grafana` | `grafana/grafana:11.2.0` | 3000 | Dashboards |
| `order-service` | Built from `order-service/Dockerfile` | 8081 | Order REST API + consumer |
| `inventory-service` | Built from `inventory-service/Dockerfile` | 8082 | Stock reservation + consumer |
| `notification-service` | Built from `notification-service/Dockerfile` | 8083 | Notification log + consumer |

**Start-up ordering via health checks:**
- Application services depend on `kafka` (health check: `kafka-topics.sh --list`) and their respective database (health check: `pg_isready`).
- `kafka-ui` depends on `kafka`.
- `grafana` depends on `prometheus`.
- Application service health check: `wget -qO- http://localhost:808X/actuator/health`.

**Environment variables** (from `infrastructure/.env`):

```
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ORDER_DB_URL=jdbc:postgresql://order-db:5432/orderdb
ORDER_DB_USER=orderuser
ORDER_DB_PASSWORD=orderpass
INVENTORY_DB_URL=jdbc:postgresql://inventory-db:5432/inventorydb
INVENTORY_DB_USER=inventoryuser
INVENTORY_DB_PASSWORD=inventorypass
NOTIFICATION_DB_URL=jdbc:postgresql://notification-db:5432/notificationdb
NOTIFICATION_DB_USER=notificationuser
NOTIFICATION_DB_PASSWORD=notificationpass
GF_SECURITY_ADMIN_PASSWORD=admin
```

**Dockerfiles** use a two-stage build:
1. **Build stage:** `eclipse-temurin:21-jdk-alpine` + Maven 3.9.9 installed via curl. Copies POMs first (layer cache), then source, then runs `mvn package -DskipTests`.
2. **Runtime stage:** `eclipse-temurin:21-jre-alpine`. Creates a non-root `appuser`, copies the fat JAR, sets ownership, exposes the port, adds a `HEALTHCHECK`.

---

## 13. Running the project locally

```bash
# 1. Copy the .env file — REQUIRED; docker-compose.yml reads from it
cp infrastructure/.env.example infrastructure/.env

# 2. Build all Maven modules (skipping tests for speed)
mvn clean package -DskipTests

# 3. Start everything — builds Docker images, starts all containers
docker compose -f infrastructure/docker-compose.yml up --build

# 4. Wait until all three services show healthy (1–2 minutes)
docker compose -f infrastructure/docker-compose.yml ps

# 5. Place an order that will be CONFIRMED (p-100 has 10 units)
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-001" \
  -d '{"customerId":"c-1001","items":[{"productId":"p-100","quantity":2}]}'

# 6. Poll for status (replace {orderId} with the UUID from step 5)
curl http://localhost:8081/api/v1/orders/{orderId}

# 7. Place an order that will be REJECTED (p-200 has 0 units)
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-002" \
  -d '{"customerId":"c-1002","items":[{"productId":"p-200","quantity":1}]}'

# 8. Test idempotency — same Idempotency-Key returns the same orderId
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-001" \
  -d '{"customerId":"c-9999","items":[{"productId":"p-300","quantity":1}]}'
```

**Service URLs:**
- Swagger UI: http://localhost:8081/swagger-ui.html
- Kafka UI: http://localhost:8080
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin / admin)
- Inventory debug: http://localhost:8082/api/v1/inventory/p-100

---

## 14. Testing strategy

**Unit tests** (JUnit 5 + Mockito): test validation logic, status transition rules, reservation rules, and idempotency logic in isolation, with mocked repositories.

**Integration tests** (Spring Boot Test + Testcontainers + Awaitility): spin up real Kafka (`confluentinc/cp-kafka:7.7.0`) and PostgreSQL (`postgres:16.3`) containers for each test class. Use `@DynamicPropertySource` to inject the container connection strings.

Example from `OrderIntegrationTest`:
- `placeOrder_savedAsPendingAndOutboxRecordWritten` — POST an order, assert 202, assert `outbox_events` row exists, assert `orders.status = PENDING`.
- `placeOrder_idempotencyKey_returnsSameOrder` — POST twice with the same `Idempotency-Key`, assert both return the same `orderId`.
- `placeOrder_invalidBody_returns400` — POST an empty `customerId` and empty `items`, assert 400.

**Test configuration** (`order-service/src/test/resources/application-test.yml`): overrides are minimal; Testcontainers injects the actual URLs via `@DynamicPropertySource`.

**Scenarios the test suite must cover** (from the project documentation):
- Enough stock → `CONFIRMED`; no stock → `REJECTED`
- Two concurrent orders, limited stock → no overselling
- Multi-product order, one item short → no partial reservation
- Duplicate `OrderCreated` → stock not deducted twice
- Duplicate inventory result → order/notification not duplicated
- Same `Idempotency-Key` → one order only
- Kafka down → outbox holds events; publishes after restart
- Malformed event → no retries, lands in DLQ, consumer keeps working
- Transient DB error → retried, then succeeds

**Run tests:**
```bash
# Full suite (requires Docker for Testcontainers)
mvn verify

# Single service
mvn verify -pl order-service
```

---

## 15. CI pipeline

`.github/workflows/ci.yml` runs on push or pull request to `main` or `develop`:

1. **Checkout** code.
2. **Set up JDK 21** (Temurin distribution, Maven cache enabled).
3. **Build and test** — `mvn verify --batch-mode --no-transfer-progress`. This compiles, runs unit tests, and runs integration tests (Testcontainers pulls Docker images on the GitHub-hosted runner).
4. **Publish test results** using `dorny/test-reporter@v1` from Surefire XML reports.
5. Coverage check step (currently just an echo; can be wired to JaCoCo report).

---

## 16. Architecture decision records

**ADR 001 — Use Kafka for inter-service communication** (`docs/adr/001-kafka-over-http.md`)

- **Status:** Accepted
- **Decision:** All inter-service events go through Kafka, not REST.
- **Consequences:** Order Service can accept orders even when Inventory Service is down; each service scales independently; new consumers can subscribe without modifying producers; adds operational complexity.

**ADR 002 — Transactional outbox for reliable event publishing** (`docs/adr/002-transactional-outbox.md`)

- **Status:** Accepted
- **Decision:** Write business changes and outbox events in one database transaction; a background scheduler publishes pending rows.
- **Consequences:** Events are never lost on crash; consumers must be idempotent; adds up to 500 ms of polling latency.

---

## 17. Known limitations and roadmap

**Current limitations:**

| Limitation | Consequence |
|---|---|
| Reservations never expire | A stuck order leaves stock reserved forever; needs a timeout + `InventoryReleased` event |
| No payment step | Adding payment would require a saga with compensating transactions |
| `event-contracts` module instead of a schema registry | Schema evolution requires re-deploying all services; a schema registry (Confluent or Apicurio) would decouple this |
| Outbox uses polling | Up to 500 ms latency; Change Data Capture (Debezium) would eliminate this |
| Single Kafka broker, no replication | Acceptable for local dev; production needs 3 brokers with `min.insync.replicas=2` |
| In-memory timer tracking | `timerSamples` map is lost on restart; not suitable for SLA measurement in production |

**Planned phases:**

| Phase | What it adds |
|---|---|
| 1. Foundation | ✅ Done — Maven multi-module, Docker Compose, Flyway, health checks |
| 2. Core workflow | ✅ Done — Order API, inventory, notifications, full happy/rejection paths |
| 3. Reliability | ✅ Done — Idempotency, atomic reservation, retries, DLQ, outbox |
| 4. Observability | ✅ Done — Structured logs, Micrometer metrics, Grafana dashboard |
| 5. Testing and load | ✅ Done — Testcontainers integration tests, CI pipeline; JMeter scripts in `load-tests/` |
| 6. RabbitMQ edition | 🔲 Planned — Replicate the same workflow on RabbitMQ; compare the two brokers |

**Cloud-readiness already in place:** stateless services, environment-variable configuration, Actuator health/readiness endpoints, graceful shutdown (`server.shutdown=graceful`), JSON logs, Prometheus metrics, non-root Docker images.

---

## 18. Quick-reference cheat-sheet

### Ports

| Service | Port |
|---|---|
| Order Service REST API | 8081 |
| Inventory Service (debug only) | 8082 |
| Notification Service | 8083 |
| Kafka UI | 8080 |
| Kafka broker | 9092 |
| Prometheus | 9090 |
| Grafana | 3000 |
| order-db (PostgreSQL) | 5433 |
| inventory-db (PostgreSQL) | 5434 |
| notification-db (PostgreSQL) | 5435 |

### Topics

| Topic | Producer | Consumers |
|---|---|---|
| `orders.created` | Order Service | Inventory Service (`inventory-group`) |
| `inventory.reserved` | Inventory Service | Order Service (`order-status-group`), Notification Service (`notification-group`) |
| `inventory.rejected` | Inventory Service | Order Service (`order-status-group`), Notification Service (`notification-group`) |
| `orders.created.dlq` | Error handler | Manual inspection |
| `inventory.reserved.dlq` | Error handler | Manual inspection |
| `inventory.rejected.dlq` | Error handler | Manual inspection |

### Order status lifecycle

```
                   POST /api/v1/orders
                          │
                          ▼
                       PENDING
                          │
          ┌───────────────┴───────────────┐
          │                               │
   InventoryReserved               InventoryRejected
          │                               │
          ▼                               ▼
       CONFIRMED                       REJECTED
      (final state)                  (final state)
```

### Seed products

| productId | Stock |
|---|---|
| `p-100` | 10 units |
| `p-200` | 0 units (always rejects) |
| `p-300` | 5 units |

### Key design rules (memorize these)

1. **No service calls another over REST** for the order workflow — only Kafka.
2. **No shared databases** — each service owns its schema entirely.
3. **Every event handler is idempotent** — `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` before any business logic.
4. **Business change + outbox write = one transaction** — the outbox publisher handles the Kafka send separately.
5. **Stock reservation uses one conditional SQL UPDATE** — no read-then-write; zero affected rows = out of stock.
6. **A final order status never changes** — `UPDATE WHERE status = 'PENDING'` guards every status transition.
7. **Permanent errors go straight to the DLQ** — no retries for bad JSON or `IllegalArgumentException`.
8. **Items are reserved in `productId` order** — prevents deadlocks when concurrent orders compete for overlapping products.
