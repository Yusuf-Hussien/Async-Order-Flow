# OrderFlow — System Design Diagrams

## 1. High-Level Architecture

```mermaid
graph TB
    Client(["👤 Client"])

    subgraph "Order Service · :8081"
        OC["REST Controller\n/api/v1/orders"]
        OS["OrderService"]
        OP["OutboxPublisher\n@Scheduled 500ms"]
        OK["OrderEventConsumer\norder-status-group"]
        ODB[("orders DB\nPostgreSQL :5433")]
    end

    subgraph "Kafka Broker · :9092"
        T1["orders.created\n3 partitions"]
        T2["inventory.reserved\n3 partitions"]
        T3["inventory.rejected\n3 partitions"]
        D1["orders.created.dlq"]
        D2["inventory.reserved.dlq"]
        D3["inventory.rejected.dlq"]
    end

    subgraph "Inventory Service · :8082"
        IC["OrderCreatedConsumer\ninventory-group"]
        IS["InventoryService\n@Transactional NESTED"]
        IP["OutboxPublisher\n@Scheduled 500ms"]
        IDB[("inventory DB\nPostgreSQL :5434")]
    end

    subgraph "Notification Service · :8083"
        NC["InventoryResultConsumer\nnotification-group"]
        NS["NotificationService"]
        NDB[("notification DB\nPostgreSQL :5435")]
    end

    subgraph "Observability"
        PR["Prometheus · :9090"]
        GR["Grafana · :3000"]
        KU["Kafka UI · :8080"]
    end

    Client -->|"POST /api/v1/orders"| OC
    Client -->|"GET /api/v1/orders/{id}"| OC
    OC --> OS
    OS -->|"save order + outbox\n(1 transaction)"| ODB
    OP -->|"poll PENDING\nFOR UPDATE SKIP LOCKED"| ODB
    OP -->|"produce"| T1

    T1 -->|"consume"| IC
    IC --> IS
    IS -->|"decrement stock\nsave reservation + outbox\n(savepoint)"| IDB
    IP -->|"poll PENDING"| IDB
    IP -->|"produce"| T2
    IP -->|"produce"| T3

    T2 -->|"consume"| OK
    T3 -->|"consume"| OK
    OK -->|"UPDATE status\nWHERE PENDING"| ODB

    T2 -->|"consume"| NC
    T3 -->|"consume"| NC
    NC --> NS
    NS -->|"save notification"| NDB

    T1 -.->|"on permanent failure"| D1
    T2 -.->|"on permanent failure"| D2
    T3 -.->|"on permanent failure"| D3

    PR -->|"scrape /actuator/prometheus"| OC
    PR -->|"scrape"| IC
    PR -->|"scrape"| NC
    GR --> PR
    KU -->|"inspect"| T1
    KU -->|"inspect"| T2
    KU -->|"inspect"| T3
```

---

## 2. Order Lifecycle (State Machine)

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /api/v1/orders\n(order saved + outbox written)

    PENDING --> CONFIRMED : InventoryReserved received\n(UPDATE WHERE status=PENDING)
    PENDING --> REJECTED  : InventoryRejected received\n(UPDATE WHERE status=PENDING)

    CONFIRMED --> [*] : final state — no further transitions
    REJECTED  --> [*] : final state — no further transitions

    note right of PENDING
        A late or duplicate event
        cannot overwrite a final state.
        The WHERE clause guards it.
    end note
```

---

## 3. Happy Path — Sequence Diagram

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

    Client->>+OS: POST /api/v1/orders {customerId, items}
    OS->>ODB: BEGIN TX<br/>INSERT orders (status=PENDING)<br/>INSERT outbox_events (PENDING)<br/>COMMIT
    OS-->>-Client: 202 Accepted {orderId, status=PENDING}

    Note over OS,ODB: OutboxPublisher polls every 500ms
    OS->>ODB: SELECT outbox PENDING FOR UPDATE SKIP LOCKED
    OS->>K: produce → orders.created (key=orderId)
    OS->>ODB: UPDATE outbox SET status=PUBLISHED

    K->>+IS: consume orders.created (inventory-group)
    IS->>IDB: BEGIN TX<br/>INSERT processed_events<br/>SAVEPOINT<br/>UPDATE inventory SET qty=qty-N WHERE qty>=N<br/>INSERT reservations<br/>INSERT outbox_events(InventoryReserved)<br/>RELEASE SAVEPOINT<br/>COMMIT
    IS->>IDB: OutboxPublisher: SELECT PENDING outbox
    IS->>K: produce → inventory.reserved (key=orderId)
    IS->>IDB: UPDATE outbox SET status=PUBLISHED
    deactivate IS

    par order-status-group
        K->>+OS: consume inventory.reserved
        OS->>ODB: INSERT processed_events<br/>UPDATE orders SET status=CONFIRMED WHERE status=PENDING
        deactivate OS
    and notification-group
        K->>+NS: consume inventory.reserved
        NS->>NS: log "Order X confirmed; 2×p-100 for c-1001"
        NS->>NS: INSERT notifications (type=CONFIRMATION)
        deactivate NS
    end

    Client->>OS: GET /api/v1/orders/{orderId}
    OS-->>Client: 200 {status: CONFIRMED}
```

---

## 4. Rejection Path — Sequence Diagram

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

    Client->>+OS: POST /api/v1/orders {items: [{p-200, qty:1}]}
    OS->>ODB: INSERT orders(PENDING) + outbox
    OS-->>-Client: 202 Accepted

    OS->>K: produce → orders.created

    K->>+IS: consume orders.created
    IS->>IDB: BEGIN TX · INSERT processed_events · SAVEPOINT
    IS->>IDB: UPDATE inventory WHERE qty>=1 → 0 rows (p-200 has 0 stock)
    IS->>IDB: ROLLBACK TO SAVEPOINT  ← undoes any partial decrements
    IS->>IDB: INSERT outbox_events(InventoryRejected, reason=INSUFFICIENT_STOCK)
    IS->>IDB: COMMIT  ← processed_events marker + rejection outbox committed
    IS->>K: produce → inventory.rejected
    deactivate IS

    par order-status-group
        K->>OS: consume inventory.rejected
        OS->>ODB: UPDATE orders SET status=REJECTED WHERE status=PENDING
    and notification-group
        K->>NS: consume inventory.rejected
        NS->>NS: log "Order X rejected: INSUFFICIENT_STOCK"
        NS->>NS: INSERT notifications (type=REJECTION)
    end

    Client->>OS: GET /api/v1/orders/{orderId}
    OS-->>Client: 200 {status: REJECTED, rejectionReason: INSUFFICIENT_STOCK}
```

---

## 5. Reliability Patterns — Transactional Outbox

```mermaid
flowchart LR
    subgraph "One Database Transaction"
        A["INSERT orders\n(status=PENDING)"] --> B["INSERT outbox_events\n(status=PENDING, payload=JSON)"]
    end

    B --> C{"Transaction\ncommit?"}
    C -->|"success"| D["OutboxPublisher\npoll every 500ms\nFOR UPDATE SKIP LOCKED"]
    C -->|"failure"| E["Both rows\nrolled back\nNo orphaned event"]

    D --> F["kafkaTemplate.send()\ntopic + key + payload"]
    F --> G{"Kafka ack?"}
    G -->|"success"| H["UPDATE outbox\nSET status=PUBLISHED"]
    G -->|"failure"| I["Leave as PENDING\nRetry next cycle"]

    style E fill:#f96,color:#000
    style H fill:#6a6,color:#fff
    style I fill:#fa0,color:#000
```

---

## 6. Reliability Patterns — Idempotent Consumer

```mermaid
flowchart TD
    A["Message arrives\neventId = X"] --> B

    B["BEGIN TRANSACTION"]
    B --> C["INSERT processed_events\nON CONFLICT DO NOTHING"]
    C --> D{"Rows\ninserted?"}

    D -->|"0 rows — duplicate"| E["Log duplicate\nReturn early\nCommit empty TX"]
    D -->|"1 row — first time"| F["Apply business change\ne.g. reserve stock"]

    F --> G["Write outbox event\n(if publishing needed)"]
    G --> H["COMMIT\nmarker + change\ntogether"]

    H --> I["Offset committed\nafter return"]
    E --> I

    style E fill:#fa0,color:#000
    style H fill:#6a6,color:#fff
```

---

## 7. Infrastructure — Docker Compose Services

```mermaid
graph TB
    subgraph "Host ports"
        P8080["8080 Kafka UI"]
        P8081["8081 Order Service"]
        P8082["8082 Inventory Service"]
        P8083["8083 Notification Service"]
        P9090["9090 Prometheus"]
        P3000["3000 Grafana"]
        P5433["5433 orders DB"]
        P5434["5434 inventory DB"]
        P5435["5435 notification DB"]
        P9092["9092 Kafka"]
    end

    subgraph "orderflow-network (bridge)"
        KF["kafka\napache/kafka:3.8.0\nKRaft mode"]
        KU["kafka-ui\nprovectuslabs/kafka-ui:v0.7.2"]
        ODB["order-db\npostgres:16.3"]
        IDB["inventory-db\npostgres:16.3"]
        NDB["notification-db\npostgres:16.3"]
        PR["prometheus\nprom/prometheus:v2.54.0"]
        GR["grafana\ngrafana/grafana:11.2.0"]
        OS["order-service\neclipse-temurin:21-jre"]
        IS["inventory-service\neclipse-temurin:21-jre"]
        NS["notification-service\neclipse-temurin:21-jre"]
    end

    P9092 --- KF
    P8080 --- KU
    P5433 --- ODB
    P5434 --- IDB
    P5435 --- NDB
    P9090 --- PR
    P3000 --- GR
    P8081 --- OS
    P8082 --- IS
    P8083 --- NS

    OS -->|"depends_on healthy"| KF
    OS -->|"depends_on healthy"| ODB
    IS -->|"depends_on healthy"| KF
    IS -->|"depends_on healthy"| IDB
    NS -->|"depends_on healthy"| KF
    NS -->|"depends_on healthy"| NDB
    KU -->|"depends_on healthy"| KF
    GR --> PR
```
