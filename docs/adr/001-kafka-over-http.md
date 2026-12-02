# ADR 001: Use Kafka for inter-service communication

**Status**: Accepted

**Context**: Three services need to cooperate on the order workflow. Options are synchronous REST calls or asynchronous messaging.

**Decision**: Use Apache Kafka for all inter-service events.

**Consequences**:
- Order Service can accept orders even when Inventory Service is down
- Each service scales independently
- New consumers can be added without modifying producers
- Adds operational complexity (Kafka cluster, topic management)
