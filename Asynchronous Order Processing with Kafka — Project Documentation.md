# Asynchronous Order Processing with Kafka — Project Documentation

Dec 1, 2026 · @Yusuf

## 1. Overview

OrderFlow is a small event-driven e-commerce backend in which three Spring Boot services cooperate only through Apache Kafka events, built with production-style practices (idempotency, outbox, observability, tests) so it can move to the cloud later without redesign.

**Business flow.** A customer places an order. The system saves it, checks stock, reserves stock if available, and then confirms or rejects the order and notifies the customer.

**Objectives.**

- Build a working event-driven application with Java, Spring Boot, Apache Kafka and Docker.
- Practice producers, consumers, topics, consumer groups, message keys and JSON serialization.
- Keep services loosely coupled, each owning its own data.
- Survive duplicate messages, transient failures, concurrent stock reservations and crashes.
- Add observability and load testing to see how the system behaves under stress.
- Re-implement the workflow on RabbitMQ and compare the two brokers.

**Scope.**

- Order Service: REST API, order database, publishes `OrderCreated`, consumes inventory results to set the final status.
- Inventory Service: consumes `OrderCreated`, atomically reserves stock, publishes `InventoryReserved` or `InventoryRejected`.
- Notification Service: consumes inventory results and logs a confirmation or rejection message, with optional notification history.
- Bonus: the same workflow on RabbitMQ, plus a Kafka vs RabbitMQ comparison.

**Technology stack.**

| Layer | Choice |
| --- | --- |
| Language | Java 21 |
| Framework | Spring Boot 3.5.x (pin the exact patch version in the parent POM), Spring Web, Validation, Data JPA, Actuator |
| Messaging | Apache Kafka with Spring for Apache Kafka; RabbitMQ with Spring AMQP (bonus) |
| Database | PostgreSQL, one database per service, Flyway migrations |
| Serialization | JSON (Jackson) |
| Build | Maven multi-module project |
| API docs | springdoc-openapi (Swagger UI) |
| Testing | JUnit 5, Mockito, Testcontainers, Awaitility |
| Observability | Micrometer, Prometheus, Grafana, structured logs; OpenTelemetry tracing later |
| Load testing | JMeter |
| CI | GitHub Actions |
| Packaging | Docker and Docker Compose |

**Guiding principles.**

- Build a small system correctly before expanding it: three well-designed services beat many unfinished ones.
- Use messaging for the order workflow; keep REST for client-facing APIs.
- Treat duplicate delivery as normal and make every handler idempotent.
- Enforce correctness with database constraints and transactions.
- Add reliability patterns step by step and test each failure mode.
- Cloud, Kubernetes and DevOps come later; section 13 lists what is already prepared for them.

**Why asynchronous.** If Inventory is down, Order Service still accepts orders and they wait in Kafka. Each service scales on its own, and a new consumer (analytics, shipping) can be added without touching the producers.

## 2. Architecture

Order, Inventory and Notification never call each other: every hop goes through Kafka, so each service can fail, restart or scale on its own.

&#91;embedded content: event flow · 6 steps across 5 participants\]

The diagram shows the full path of one order. Steps 4 to 6 repeat for both outcomes.

**Happy path (stock available)**

1. The customer POSTs an order. Order Service validates it, saves it as `PENDING` and writes an outbox record in the same database transaction, then answers `202 Accepted`.
2. The outbox publisher sends `OrderCreated` to Kafka, keyed by `orderId`.
3. Inventory Service consumes it, reserves every line item atomically in one transaction and publishes `InventoryReserved`.
4. Order Service sets the order to `CONFIRMED`; Notification Service logs a confirmation message.

**Rejection path (stock short)**

1. Steps 1 to 3 are the same, but Inventory finds at least one item short and deducts nothing.
2. It publishes `InventoryRejected` with a reason (`INSUFFICIENT_STOCK`) and the available quantity per item.
3. Order Service sets the order to `REJECTED`; Notification Service logs a rejection message.

**Order lifecycle**

| Status | Meaning |
| --- | --- |
| `PENDING` | Accepted by the API and saved; asynchronous processing has not finished |
| `PROCESSING` | Optional state for visibility while Inventory works; skip it in the first version |
| `CONFIRMED` | Reservation succeeded; final state |
| `REJECTED` | Reservation failed or the order cannot be fulfilled; final state |

A final state never changes again, so a late or repeated event cannot overwrite it.

**Ownership rules**

- Each service owns its own database. No shared tables, no cross-service queries.
- Services share event contracts (DTOs and schemas), never entities or business logic.
- Order Service is the only writer of order status; Inventory Service is the only writer of stock.
- REST is for client-facing APIs; services never call each other over REST for the order workflow.

## 3. Event contracts, topics and consumer groups

Three business topics carry the workflow, every message is keyed by `orderId`, and every event uses one versioned envelope.

**Topics**

| Topic | Key | Producer | Consumer group (service) | DLQ |
| --- | --- | --- | --- | --- |
| `orders.created` | `orderId` | Order Service | `inventory-group` (Inventory) | `orders.created.dlq` |
| `inventory.reserved` | `orderId` | Inventory Service | `order-status-group` (Order), `notification-group` (Notification) | `inventory.reserved.dlq` |
| `inventory.rejected` | `orderId` | Inventory Service | `order-status-group` (Order), `notification-group` (Notification) | `inventory.rejected.dlq` |

**Naming convention.** Lowercase, dot-separated `<domain>.<event>`; the dead letter queue of a topic is always `<topic>.dlq`; consumer groups are named after the service role.

**Topic configuration**

| Setting | Local value | Production note |
| --- | --- | --- |
| Partitions | 3 per topic (DLQ topics too, so a record keeps its partition) | Size for target throughput and consumer count |
| Replication factor | 1 | 3, with `min.insync.replicas=2` |
| Retention | 7 days for business topics, 14 days for DLQs | Long enough to recover from a weekend outage |
| Cleanup policy | `delete` | Same |

**Why `orderId` is the message key.** Kafka sends records with the same key to the same partition, so all events of one order stay in order. Different orders spread across partitions and consumers.

**Why separate consumer groups on the result topics.** Each group receives every message. Order Service and Notification Service both need every result, so they use different groups. Instances of the same service share one group, so each message is handled once per service.

**Event envelope.** Every event carries the same header fields so consumers can deduplicate, route and evolve safely.

| Field | Purpose |
| --- | --- |
| `eventId` | UUID unique per event, the idempotency key |
| `eventType` | `OrderCreated`, `InventoryReserved` or `InventoryRejected` |
| `eventVersion` | Integer schema version, starts at 1 |
| `occurredAt` | ISO-8601 UTC timestamp |
| `orderId` | Business id, also the Kafka key |

The correlation id for tracing travels as a Kafka header, not in the body.

**OrderCreated** (`orders.created`)

```json
{
  "eventId": "6f1c2d9e-3b5a-4c8e-9a41-0d7e2b1f5a10",
  "eventType": "OrderCreated",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:00Z",
  "orderId": "b3a0c4f2-7e1d-4a55-8c3b-2f9e6d1a7b01",
  "customerId": "c-1001",
  "items": [
    { "productId": "p-100", "quantity": 2 }
  ]
}
```

**InventoryReserved** (`inventory.reserved`)

```json
{
  "eventId": "0a9d7e44-12c5-4f6b-b8d3-5e2a9c3f1d22",
  "eventType": "InventoryReserved",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:01Z",
  "orderId": "b3a0c4f2-7e1d-4a55-8c3b-2f9e6d1a7b01",
  "customerId": "c-1001",
  "reservationId": "d41b6a90-5c7e-4e2f-a3b8-91c0f7e2a455",
  "items": [
    { "productId": "p-100", "quantity": 2 }
  ]
}
```

**InventoryRejected** (`inventory.rejected`)

```json
{
  "eventId": "e2b8c1a7-9d34-4b10-a6f5-7c1d0e3b4a33",
  "eventType": "InventoryRejected",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T19:45:01Z",
  "orderId": "c7d2e9f1-4a83-4b6c-8e15-3a0f9b2d6c77",
  "customerId": "c-1002",
  "reason": "INSUFFICIENT_STOCK",
  "items": [
    { "productId": "p-200", "requestedQuantity": 1, "availableQuantity": 0 }
  ]
}
```

`customerId` is repeated in the result events so Notification Service never has to call Order Service.

**Evolving contracts**

- Within one `eventVersion`, only add optional fields. Consumers ignore unknown fields (`FAIL_ON_UNKNOWN_PROPERTIES=false`).
- A breaking change gets a new `eventVersion`; producers and consumers roll out in a safe order (consumers first).
- An unsupported `eventVersion` is a permanent failure: no retries, straight to the DLQ.
- Event classes live in the `event-contracts` module as immutable Java records; no business logic there.

**Serialization.** Producers use Spring Kafka's `JsonSerializer` with a `String` key. Consumers use `ErrorHandlingDeserializer` wrapping `JsonDeserializer`, with type headers turned off, a default type per listener and trusted packages limited to `event-contracts`. A malformed message then becomes a handled error and goes to the DLQ instead of blocking the partition.

## 4. Data model

Each service has its own PostgreSQL database, created and evolved only through Flyway migrations, and the database itself enforces the rules that must never break.

**Order Service database**

| Table | Columns | Notes |
| --- | --- | --- |
| `orders` | `id` (UUID, PK), `customer_id`, `status`, `rejection_reason`, `idempotency_key` (unique, nullable), `version`, `created_at`, `updated_at` | `status` is `PENDING`, `CONFIRMED` or `REJECTED`; `version` is the JPA `@Version` column |
| `order_items` | `id`, `order_id` (FK), `product_id`, `quantity` | `CHECK (quantity > 0)` |
| `outbox_events` | `id` (UUID, PK), `aggregate_id`, `topic`, `message_key`, `event_type`, `payload` (JSONB), `status`, `created_at`, `published_at` | Written in the same transaction as the order; `status` is `PENDING` or `PUBLISHED` |
| `processed_events` | `event_id` (PK), `processed_at` | Idempotency log for inventory result events |

**Inventory Service database**

| Table | Columns | Notes |
| --- | --- | --- |
| `inventory` | `product_id` (PK), `available_quantity`, `updated_at` | `CHECK (available_quantity >= 0)` makes overselling impossible even if code is wrong |
| `reservations` | `id` (UUID, PK), `order_id` (unique), `status`, `created_at` | One reservation per order |
| `reservation_items` | `reservation_id` (FK), `product_id`, `quantity` | What was reserved, needed for a later release |
| `outbox_events` | same shape as in Order Service | Inventory results are published through the outbox too |
| `processed_events` | `event_id` (PK), `processed_at` | Idempotency log for `OrderCreated` |

**Notification Service database (optional)**

| Table | Columns | Notes |
| --- | --- | --- |
| `notifications` | `id`, `order_id`, `event_id` (unique), `type`, `status`, `message`, `created_at` | `type` is confirmation or rejection; `status` is `PENDING`, `SENT` or `FAILED`; the unique `event_id` doubles as idempotency |

**Indexes and constraints**

- Unique constraints: `orders.idempotency_key`, `reservations.order_id`, `notifications.event_id`.
- Index `orders (status, created_at)` for status queries, and a partial index on `outbox_events (created_at) WHERE status = 'PENDING'` for the publisher.
- Foreign keys between items and their parent; `NOT NULL` on every required column.

**Migrations.** Files live in `src/main/resources/db/migration` as `V1__init.sql`, `V2__...`. Hibernate runs with `ddl-auto=validate`, so the schema is never changed by the application. Seed stock (for example `p-100` with 10 units and `p-200` with 0 units) goes in a migration under a `local` profile only.

**Order status rule.** A status update applies only while the order is still `PENDING` (`UPDATE ... WHERE id = ? AND status = 'PENDING'`), so a late or repeated event cannot overwrite a final state.

## 5. Service design and REST API

Each service is a separate Spring Boot application with one clear job, thin Kafka listeners and its business logic in plain service classes.

### Order Service (port 8081)

- Exposes a versioned REST API; the order workflow itself runs through Kafka.
- On create: validate, save the order as `PENDING` and an outbox record in one transaction, answer `202 Accepted`.
- Listens to `inventory.reserved` and `inventory.rejected` in `order-status-group` and moves the order to `CONFIRMED` or `REJECTED`.

| Method | Path | Result |
| --- | --- | --- |
| POST | `/api/v1/orders` | `202 Accepted`, `Location` header, body with `orderId` and status `PENDING` |
| GET | `/api/v1/orders/{orderId}` | `200` with the current status, or `404` |
| GET | `/api/v1/orders?status=&page=&size=` | `200` with a page of orders (default size 20, maximum 100) |

The client polls `GET /api/v1/orders/{orderId}` until the status is final. `POST` accepts an optional `Idempotency-Key` header: a retry with the same key returns the original order instead of creating a second one.

```json
{
  "customerId": "c-1001",
  "items": [
    { "productId": "p-100", "quantity": 2 }
  ]
}
```

**Validation.** Bean Validation on the request: `customerId` not blank, `items` between 1 and 50 entries, `productId` not blank, `quantity` between 1 and 1000, no duplicate `productId` in one order.

**Error responses.** One `@RestControllerAdvice` returns RFC 7807 problem details (`application/problem+json`) with the right status: `400` validation, `404` unknown order, `409` idempotency conflict, `500` unexpected (no stack trace in the body).

```json
{
  "type": "https://orderflow.local/problems/validation-error",
  "title": "Validation failed",
  "status": 400,
  "detail": "items[0].quantity must be between 1 and 1000",
  "instance": "/api/v1/orders"
}
```

### Inventory Service (port 8082)

- Listens to `orders.created` in `inventory-group`.
- For each event, in one database transaction: record the `eventId`, reserve every item atomically (section 6), write the reservation and an outbox record for `InventoryReserved` or `InventoryRejected`.
- Exposes only Actuator endpoints and, optionally, a read-only `GET /api/v1/inventory/{productId}` for debugging.

### Notification Service (port 8083)

- Listens to both result topics in `notification-group`, with separate confirmation and rejection handlers.
- Logs a line such as `Order <id> confirmed; 2 x p-100 reserved for customer c-1001` or `Order <id> rejected: INSUFFICIENT_STOCK`.
- Stores notification history (`PENDING`, `SENT`, `FAILED`) and has a property that simulates failures, so retries and the DLQ can be exercised.

### Kafka configuration highlights

| Setting | Value | Reason |
| --- | --- | --- |
| Producer `acks` | `all` | Wait for all in-sync replicas before confirming a send |
| Producer `enable.idempotence` | `true` | Broker drops duplicates caused by producer retries |
| Producer `delivery.timeout.ms` | bounded (for example 30000) | A stuck send fails instead of hanging; the outbox retries it |
| Consumer `enable.auto.commit` | `false` | Spring commits offsets after the listener succeeds |
| Listener ack mode | `RECORD` | Commit after each processed record |
| Consumer `auto.offset.reset` | `earliest` | A new group reads existing messages |
| Consumer `max.poll.interval.ms` | above worst-case handling time | Avoids needless rebalances |
| Concurrency | `3` per listener | One thread per partition in the local setup |

## 6. Reliability patterns

Kafka delivers each message at least once and a service can crash between any two steps, so correctness rests on database transactions, idempotent handlers, the outbox, and retries with a DLQ, never on assuming exactly-once delivery.

### Atomic stock reservation

Two concurrent orders can read the same stock and both succeed. Avoid read-then-write; use one conditional update per item and check the affected-row count.

```sql
UPDATE inventory
SET available_quantity = available_quantity - :quantity,
    updated_at = now()
WHERE product_id = :productId
  AND available_quantity >= :quantity;
```

One affected row means the item is reserved; zero means stock was too low or the product is unknown. A multi-item order must be all or nothing, and items are processed in `productId` order so concurrent orders lock rows in the same order and avoid deadlocks.

```java
@Transactional(propagation = Propagation.NESTED)
public Reservation reserve(OrderCreated event) {
    event.items().stream()
        .sorted(Comparator.comparing(Item::productId))
        .forEach(item -> {
            int updated = inventoryRepository.decrementIfAvailable(item.productId(), item.quantity());
            if (updated == 0) {
                throw new InsufficientStockException(item.productId()); // undoes every deduction
            }
        });
    return reservationRepository.save(Reservation.of(event));
}
```

The nested transaction (a savepoint, or `REQUIRES_NEW` with a pool big enough for two connections per handler) lets the caller undo only the deductions and still record the rejection.

### Idempotency

A message can arrive twice (restart before the offset commit, rebalance, outbox republish). Handling the same `eventId` twice must be harmless.

1. Start a database transaction.
2. `INSERT INTO processed_events (event_id, processed_at) ... ON CONFLICT DO NOTHING`. Zero rows inserted means the event was already handled: stop and let the offset commit.
3. Apply the business change and write any outbox record.
4. Commit. The marker and the change succeed or fail together.

```java
@Transactional
public void handle(OrderCreated event) {
    if (!processedEvents.tryInsert(event.eventId())) {
        log.info("Duplicate event {}, skipping", event.eventId());
        return;
    }
    try {
        var reservation = reservationService.reserve(event);
        outbox.add(InventoryReserved.from(event, reservation));
    } catch (InsufficientStockException e) {
        outbox.add(InventoryRejected.from(event, inventoryRepository.availability(event.items())));
    }
}
```

The primary key on `processed_events` also protects against two consumers handling the same event at the same moment. Safety nets behind it: `reservations.order_id` is unique, and order status changes apply only while the order is `PENDING`. At the API, the `Idempotency-Key` header does the same job for client retries.

### Transactional outbox

Saving to the database and publishing to Kafka are two systems. If the commit succeeds and the send fails, the order is stranded. The outbox removes that gap.

1. In one transaction, write the business change and an `outbox_events` row.
2. A background publisher reads `PENDING` rows, sends them to Kafka with the stored key, and marks them `PUBLISHED` after the broker acknowledges.
3. If the publisher crashes after sending but before marking, the row is sent again. That is fine, because consumers are idempotent.

```sql
SELECT * FROM outbox_events
WHERE status = 'PENDING'
ORDER BY created_at
LIMIT 100
FOR UPDATE SKIP LOCKED;
```

Poll every few hundred milliseconds with a small batch. Run one publisher instance per service at first so events of one order keep their order. A cleanup job deletes `PUBLISHED` rows after a few days. Change data capture (Debezium) can replace polling later. Both Order Service and Inventory Service use the same outbox code.

### Retries and dead letter queue

Classify failures first, then retry only what can succeed later.

| Failure type | Examples | Handling |
| --- | --- | --- |
| Transient | Database briefly unavailable, timeout, lock conflict | Retry with exponential back-off and jitter: about 1 s, 5 s, 25 s |
| Permanent | Invalid JSON, missing `orderId`, invalid quantity, unsupported `eventVersion` | No retries; straight to the DLQ |
| Retries exhausted | A transient error that never clears | DLQ after the last attempt |

```java
@Bean
DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template,
        (record, ex) -> new TopicPartition(record.topic() + ".dlq", record.partition()));
    var backOff = new ExponentialBackOffWithMaxRetries(3);
    backOff.setInitialInterval(1_000L);
    backOff.setMultiplier(5.0);
    backOff.setJitter(250L);
    var handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(
        IllegalArgumentException.class,
        DeserializationException.class,
        UnsupportedEventVersionException.class);
    return handler;
}
```

- The recoverer keeps the original key and adds headers with the source topic, partition and offset, plus the exception class and message. Add the retry count and a failure timestamp as extra headers.
- A DLQ listener logs each dead message at `ERROR` level and increments a metric. A controlled inspection and replay tool (admin endpoint or script) is a later milestone.
- Offsets are committed only after success or after the record reaches the DLQ, so no message is silently lost.

### Consumer crashes and offsets

If a consumer updates its database and crashes before the offset commit, the event is delivered again. The transaction plus the `processed_events` check makes that redelivery a no-op, so there is no need for end-to-end exactly-once semantics.

## 7. Backend best practices

Every service follows the same baseline, so the code stays easy to read, operate and move to the cloud later.

| Area | Practice | How OrderFlow applies it |
| --- | --- | --- |
| Layering | Thin entry points, logic in services, persistence behind repositories | `controller` and Kafka listeners only validate, map and delegate to `service` classes; DTOs are separate from JPA entities |
| API design | Versioned paths, correct status codes, validation, paging, uniform errors | `/api/v1/...`, `202` for async work, Bean Validation, RFC 7807 problem details, OpenAPI docs with springdoc |
| Configuration | Twelve-factor: config in the environment, never in code | `application.yml` with `local`, `test` and `prod` profiles; values from environment variables; typed `@ConfigurationProperties`; `.env.example` committed, `.env` ignored |
| Secrets | Never in git or images | Passwords and tokens come from environment variables now, a secrets manager later |
| Persistence | Schema as code, constraints in the database, short transactions | Flyway migrations, `ddl-auto=validate`, unique and check constraints, indexes for real queries, HikariCP pool sized deliberately, no Kafka or HTTP call inside a transaction |
| Error handling | One place for REST errors, never swallow exceptions | `@RestControllerAdvice`; listeners rethrow so the error handler retries or dead-letters; exceptions are classed retryable or permanent |
| Logging | Structured, correlated, free of sensitive data | JSON logs with `orderId`, `eventId` and a correlation id in the MDC; no personal data or secrets; sensible levels |
| Health and lifecycle | Probes and clean shutdown | Actuator liveness and readiness endpoints, `server.shutdown=graceful`, listener containers drain before stopping, timeouts on every outbound call |
| Security basics | Least privilege, validate input, keep dependencies patched | Parameterized queries through JPA, separate database users per service, only health and metrics exposed by Actuator, Dependabot or OWASP dependency-check in CI; Spring Security with JWT on the Order API is a planned step |
| Code quality | Consistent style, immutable data, automated checks | Constructor injection, Java records for events and DTOs, Spotless formatting, Checkstyle or SpotBugs in the build, small focused classes |
| Dependencies | One place for versions | Parent POM with the Spring Boot BOM, exact versions pinned, no unused libraries |
| Containers | Small, reproducible, non-root images | Multi-stage Dockerfile on a JRE base image, pinned tags, `.dockerignore`, non-root user, `HEALTHCHECK`, one process per container |
| Documentation | Decisions and usage written down | README with run steps, OpenAPI, short architecture decision records in `docs/adr`, a changelog |
| Version control | Small reviewed changes | Feature branches, pull requests, conventional commit messages, CI must pass before merge |

**Four rules of thumb**

- A listener does three things: deserialize, call a service, let errors propagate.
- Anything that must stay consistent goes in one database transaction; anything that crosses a system boundary goes through the outbox.
- Fail fast on bad configuration at startup instead of failing later at runtime.
- Prefer boring, well-known solutions; add a tool only when a concrete problem needs it.

## 8. Observability

The API answers before processing finishes, so health has to be measured across the whole order lifecycle, not by HTTP response time alone.

**Stack.** Micrometer in every service, Prometheus scraping `/actuator/prometheus`, Grafana dashboards, structured JSON logs, and OpenTelemetry tracing as a later milestone.

| Metric (Prometheus name) | Type | Why it matters |
| --- | --- | --- |
| `orders_created_total` | Counter | Incoming workload, shown as orders per second |
| `orders_completed_total{status}` | Counter | Confirmed vs rejected orders, the business outcome |
| `order_processing_seconds` | Timer | End-to-end time from `PENDING` to a final status; watch the 95th percentile |
| `kafka_consumer_fetch_manager_records_lag_max` | Kafka client gauge | Consumer backlog per group |
| `consumer_retries_total` | Counter | Rate of transient failures |
| `dlq_messages_total{topic}` | Counter | Messages that could not be processed |
| `outbox_pending_events` | Gauge | Events saved but not yet published; a rising value means a stuck publisher |
| `inventory_rejections_total{reason}` | Counter | Business-level reservation failures |
| `notification_failures_total` | Counter | Notification reliability |

The custom metrics are small Micrometer counters, timers and gauges registered in the services; the Kafka consumer lag comes from the Kafka client metrics that Spring Boot binds automatically.

**Grafana dashboard panels.** Orders per second, confirmed vs rejected, 95th percentile end-to-end duration, consumer lag per group, outbox backlog, DLQ count, plus JVM memory and database pool usage.

**Logs and correlation.** Logs are JSON. The correlation id enters as an `X-Correlation-Id` header (generated if missing), is stored with the outbox record, travels as a Kafka header, and is put back into the logging context by each consumer. Every log line about an order carries `orderId`, and every event log carries `eventId`, so one search follows an order across all three services.

**Tracing (later).** OpenTelemetry through Micrometer Tracing, with spans for the HTTP request, the outbox publish and each consumer, linked through Kafka headers.

**Alert ideas for later.** DLQ count above zero, outbox backlog growing for several minutes, consumer lag rising, and a spike in the rejection rate.

## 9. Testing strategy

Most tests are fast unit tests; a smaller set runs against real Kafka and PostgreSQL in Testcontainers; a few end-to-end tests cover the whole flow.

| Level | Focus | Tools |
| --- | --- | --- |
| Unit | Validation, status transitions, reservation rules, idempotency logic | JUnit 5, Mockito |
| Integration | Producers, consumers, outbox, repositories, transactions, error handler and DLQ | Spring Boot Test, Testcontainers (Kafka, PostgreSQL), Awaitility for async assertions |
| API | Request validation, status codes, error format | MockMvc or REST Assured |
| End to end | Order API through Kafka to the final status and the notification log | Docker Compose or Testcontainers network |

**Required scenarios**

- [ ] Order with enough stock ends `CONFIRMED`.
- [ ] Order with insufficient stock ends `REJECTED`.
- [ ] Two concurrent orders compete for limited stock: no overselling.
- [ ] Multi-product order with one short item: no partial reservation.
- [ ] Duplicate `OrderCreated` event: stock is not deducted twice.
- [ ] Duplicate inventory result: order and notification are not duplicated.
- [ ] Repeated `POST` with the same `Idempotency-Key`: one order only.
- [ ] Kafka temporarily unavailable: outbox keeps the events and publishes them later.
- [ ] Outbox publisher restarts: pending events are eventually published.
- [ ] Consumer crashes during processing: safe redelivery, no double effect.
- [ ] Malformed event or unsupported `eventVersion`: no retries, lands in the DLQ, consumer keeps running.
- [ ] Transient database error: retried with back-off, then succeeds.
- [ ] Retry limit reached: message lands in the DLQ with diagnostic headers.
- [ ] Inventory Service stopped: orders stay `PENDING`, then complete after restart.

**Quality gates in CI.** GitHub Actions runs `mvn verify` on every pull request (unit and integration tests, formatting and static checks, dependency scan) and publishes the test report. Set a coverage threshold on service classes, for example 80% line coverage, and fail the build below it.

**Load testing.** JMeter scripts in `load-tests/` create orders at a rising rate while Grafana shows lag, outbox backlog and end-to-end duration. Record throughput and 95th percentile latency, then repeat with a service stopped to see recovery time.

## 10. Project structure, Docker and running locally

One Maven multi-module repository holds the three services, the shared event contracts, the infrastructure files and the documentation.

```text
async-order-processing/
├── pom.xml                     (parent POM, pinned versions)
├── event-contracts/            (event records and JSON schemas only)
├── order-service/
│   ├── Dockerfile
│   └── src/main/
│       ├── java/.../order/
│       │   ├── controller/  service/  repository/  domain/  dto/  exception/
│       │   ├── kafka/       (listeners, error handler config)
│       │   └── outbox/      (outbox entity and publisher)
│       └── resources/db/migration/   (Flyway)
├── inventory-service/          (service, repository, kafka, outbox, domain, exception)
├── notification-service/       (service, kafka, domain, notification)
├── infrastructure/
│   ├── docker-compose.yml
│   ├── .env.example
│   ├── kafka/  postgres/
│   └── monitoring/             (prometheus.yml, Grafana dashboards)
├── load-tests/                 (JMeter plans)
├── docs/                       (adr/, diagrams/)
├── rabbitmq-version/           (bonus implementation)
├── .github/workflows/ci.yml
└── README.md
```

`event-contracts` is a small shared module. Services keep their own entities, repositories and business logic; nothing but event classes is shared. In a larger system each service would own its copy of the schema or use a schema registry.

### Docker Compose containers

| Container | Image | Port | Purpose |
| --- | --- | --- | --- |
| `kafka` | `apache/kafka` (KRaft mode, no ZooKeeper) | 9092 | Message broker |
| `kafka-ui` | `provectuslabs/kafka-ui` (optional) | 8080 | Inspect topics, keys, consumer groups, DLQs |
| `order-db` | `postgres` | 5433 | Orders database |
| `inventory-db` | `postgres` | 5434 | Inventory database |
| `notification-db` | `postgres` (optional) | 5435 | Notification history |
| `prometheus` | `prom/prometheus` | 9090 | Scrapes service metrics |
| `grafana` | `grafana/grafana` | 3000 | Dashboards |
| `order-service` | built from `order-service/Dockerfile` | 8081 | REST API, outbox, result consumer |
| `inventory-service` | built from `inventory-service/Dockerfile` | 8082 | Stock logic |
| `notification-service` | built from `notification-service/Dockerfile` | 8083 | Notification logs |

**Compose practices.**

- Pin every image tag; do not use `latest`.
- Read ports, passwords and `KAFKA_BOOTSTRAP_SERVERS` from `.env`; inside the Compose network services reach Kafka at `kafka:9092`.
- Add health checks to Kafka and PostgreSQL, and use `depends_on` with `condition: service_healthy` so services start only when their dependencies are ready.
- Use named volumes for the databases and one shared network.
- Services run Flyway migrations on startup and expose Actuator health for their own container health check.

### Run it

1. Copy the settings: `cp infrastructure/.env.example infrastructure/.env`.
2. Build all modules: `mvn clean package`.
3. Start everything: `docker compose -f infrastructure/docker-compose.yml up --build`.
4. Topics are created at startup (3 partitions each, including the `.dlq` topics).
5. Create an order for a product that has stock:

```bash
curl -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-001" \
  -d '{"customerId":"c-1001","items":[{"productId":"p-100","quantity":2}]}'
```

6. Poll `GET /api/v1/orders/{orderId}` until the status is `CONFIRMED`, and watch the Notification Service log.
7. Repeat with `p-200` (stock 0) to see `REJECTED` and the rejection log line.
8. Open Swagger UI at `http://localhost:8081/swagger-ui.html`, Kafka UI at `http://localhost:8080` and Grafana at `http://localhost:3000`.

### Definition of done

- [ ] An order ends `CONFIRMED` when stock exists and `REJECTED` when it does not.
- [ ] Stock decreases exactly once per confirmed order, even if events are delivered twice.
- [ ] No order is lost if Kafka is down when it is created; the outbox publishes it later.
- [ ] A malformed message ends in the matching `.dlq` topic and the consumer keeps working.
- [ ] Stopping Inventory Service does not stop order creation, and the backlog is processed after restart.
- [ ] Kafka UI shows the topics, consumer groups, message keys and DLQs; Grafana shows the dashboard.
- [ ] `mvn verify` passes locally and in GitHub Actions.

## 11. Bonus: the same workflow on RabbitMQ

The business logic, database tables and event JSON stay the same; only the messaging layer changes from Kafka topics to RabbitMQ exchanges, queues and routing keys, using Spring AMQP.

### Topology

One topic exchange `orders.exchange` routes events by routing key to one queue per consumer.

| Queue | Bound to `orders.exchange` with key | Consumer | Dead letter queue |
| --- | --- | --- | --- |
| `inventory.order-created.queue` | `order.created` | Inventory Service | `inventory.order-created.dlq` |
| `order.inventory-result.queue` | `inventory.*` | Order Service | `order.inventory-result.dlq` |
| `notification.inventory-result.queue` | `inventory.*` | Notification Service | `notification.inventory-result.dlq` |

Routing keys used by producers: `order.created`, `inventory.reserved`, `inventory.rejected`. The pattern `inventory.*` lets one queue receive both result types. Because each result queue is separate, both Order and Notification get every result, which matches the Kafka consumer-group behavior.

### Mapping from Kafka concepts

| Kafka | RabbitMQ |
| --- | --- |
| Topic | Exchange plus routing key |
| Consumer group | Queue (instances sharing a queue compete for messages) |
| Message key (`orderId`) | Routing key for routing; `orderId` also in the message body and as `messageId` |
| Offset commit | Message acknowledgment |
| DLQ | Dead Letter Exchange (DLX) and dead letter queue |
| Error handler back-off | Retry interceptor or delayed retry queue |

### Acknowledgments

- Use manual or container-managed acknowledgments (`acknowledge-mode: auto` in Spring AMQP): the message is acknowledged only after the listener returns without error.
- On an exception the message is rejected (`nack`). With `default-requeue-rejected: false` it is not requeued forever; it goes to the DLX.
- Use publisher confirms (`publisher-confirm-type: correlated`) and durable queues with persistent messages so a broker restart does not lose events.

### Retries and dead letter exchange

Two options, in order of simplicity:

1. **Spring retry (in the consumer).** Enable `spring.rabbitmq.listener.simple.retry` with 3 attempts and exponential back-off (1 s, 2 s, 4 s). After the last attempt, a `RejectAndDontRequeueRecoverer` rejects the message and the queue's DLX moves it to the DLQ.
2. **Delayed retry queue (broker-side).** A failed message goes to a `retry.queue` with a TTL (for example 5 s) whose own DLX points back to the main exchange, so it returns later without blocking the consumer. After a retry counter header reaches the maximum, it goes to the DLQ instead.

```java
@Bean
Queue inventoryQueue() {
    return QueueBuilder.durable("inventory.order-created.queue")
        .deadLetterExchange("orders.dlx")
        .deadLetterRoutingKey("inventory.order-created.dlq")
        .build();
}
```

### Idempotency

Use the same `processed_events` table and the same `eventId` rule as in the Kafka version. RabbitMQ can also redeliver messages (a consumer crashes before it acks), so idempotency is still required. Set `eventId` as the AMQP `messageId` property so it is easy to read. Keep the transactional outbox as well: write the event to the outbox in the same database transaction and publish it with publisher confirms, so the dual-write problem is solved the same way as with Kafka.

### Project layout

Keep a separate branch or a `rabbitmq` profile so both versions can be run and compared. Add a `rabbitmq` container (image `rabbitmq:3-management`, ports 5672 and 15672) to Docker Compose and use the management UI at `http://localhost:15672` to see exchanges, bindings, queue depths and dead letters.

## 12. Kafka vs RabbitMQ

Kafka is a distributed, replayable event log built for high throughput and many independent readers; RabbitMQ is a message broker built for flexible routing and task delivery that removes messages once they are acknowledged.

| Aspect | Apache Kafka | RabbitMQ |
| --- | --- | --- |
| Core model | Append-only log split into partitions | Exchanges route messages into queues |
| Message lifetime | Kept for a retention period, whatever consumers do | Removed after acknowledgment |
| Replay | Yes: reset the offset and reread | No by default; the message is gone once acked |
| Ordering | Guaranteed per partition (same key, same partition) | Per queue, but competing consumers can break it |
| Routing | Topic and partition, consumers filter | Direct, topic, fanout and header exchanges with routing keys |
| Consumption | Consumers pull; offsets tracked per group | Broker pushes to consumers, with acks and prefetch |
| Scaling consumers | Up to the number of partitions per group | Add consumers to a queue freely |
| Throughput | Very high, sequential disk writes and batching | High, but lower for sustained very large streams |
| Retries and DLQ | Built by the application (retry topics, DLQ) | Native dead letter exchanges, TTLs, requeue |
| Typical delivery | At least once; exactly once with transactions | At least once; at most once with auto-ack |
| Operations | More moving parts (brokers, partitions, KRaft) | Simpler to start; management UI built in |

**Choose Kafka when**

- Many services need the same events, and new consumers should be able to read history.
- You need replay, auditing, event sourcing or stream processing.
- Throughput is high and ordering per key matters (for example all events of one order).

**Choose RabbitMQ when**

- You need task queues or work distribution with per-message acknowledgment.
- Routing is complex (by type, region, priority) or you need per-message TTL and delayed retry.
- Traffic is moderate and you want quick setup and low operational cost.

**For this project.** Both work. Kafka fits the order flow well because events for one order must stay in order, several services read the same result events, and replay helps debugging. RabbitMQ fits equally well for a smaller shop, where its routing and built-in dead letter exchanges give simpler retry handling with less code.

**Benchmark.** Run the same JMeter plan against both versions and compare behavior under failure, consumer scaling, routing, retries, ordering, replay, throughput and latency. Report the conditions of each run and avoid one-line verdicts: the right choice depends on delivery model, replay needs, routing needs, operational limits and latency and throughput targets.

## 13. Roadmap, deliverables and what comes later

The project is built in six phases, and each phase ends with something that runs and is tested. The baseline in section 7 applies from phase 1.

| Phase | Scope | Done when |
| --- | --- | --- |
| 1. Foundation | Maven multi-module build, Spring Boot services, Docker Compose with Kafka and PostgreSQL, health checks, configuration, Flyway baseline | `docker compose up` starts everything healthy |
| 2. Core workflow | Order API, inventory, order lifecycle, basic events, notification logging | An order reaches `CONFIRMED` or `REJECTED` |
| 3. Reliability | Idempotency, atomic reservation, retries with back-off, DLQ, transactional outbox, failure simulation | No overselling, no duplicate effects, bad messages land in the DLQ |
| 4. Observability | Structured logs, metrics, Grafana dashboard, consumer lag, tracing | One dashboard shows the health of the order flow |
| 5. Testing and load | Testcontainers tests, concurrency and broker-failure tests, JMeter, CI pipeline | Green pipeline and a recorded throughput and latency report |
| 6. RabbitMQ edition | Exchanges, routing keys, acknowledgments, retry queues and DLX, comparison and benchmark | The same scenarios pass on RabbitMQ and the comparison is written |

**GitHub deliverables**

- Architecture and sequence diagrams.
- Event schemas and OpenAPI documentation.
- Kafka topic, partition, retention and consumer-group configuration.
- Reliability decisions written down as short architecture decision records.
- Working idempotency, atomic reservation and outbox implementations.
- Docker Compose startup instructions in the README.
- Grafana screenshots and sample metrics.
- JMeter scripts and results.
- Kafka vs RabbitMQ benchmark and analysis.
- Design trade-offs, limitations and future improvements.

**Prepared for cloud and DevOps (later)**

Cloud and DevOps work is out of scope for now. These choices keep the door open:

| Later work | What is already in place |
| --- | --- |
| Run on Kubernetes or a container service | Stateless services, one container each, health and readiness endpoints, graceful shutdown, configuration from environment variables |
| Managed Kafka and PostgreSQL | Bootstrap servers, database URLs and credentials are all environment variables; no local assumptions in code |
| Continuous delivery | GitHub Actions already builds and tests; add image build, registry push and deploy stages |
| Infrastructure as code | Compose files document the topology; translate them to Terraform or Helm charts |
| Secrets management | No secrets in git or images; swap environment variables for a secrets manager |
| Production monitoring and alerts | Prometheus metrics, JSON logs, correlation ids and tracing hooks; add alert rules and log shipping |
| Authentication and gateway | Stateless API under `/api/v1`; add Spring Security with JWT and an API gateway or ingress |
| Autoscaling | Consumer groups scale up to the partition count; scale on consumer lag |

**Known limits of this version**

- Inventory reservations never expire. A later step adds a timeout and a compensating `InventoryReleased` event.
- There is no payment step; adding one introduces a saga that can release stock on failure.
- Events are shared through one `event-contracts` module instead of a schema registry.
- The outbox uses polling instead of change data capture.
- Local Kafka runs as a single broker without replication.
