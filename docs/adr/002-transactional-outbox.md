# ADR 002: Transactional Outbox for reliable event publishing

**Status**: Accepted

**Context**: Saving to a database and publishing to Kafka are two separate systems. A crash between them strands data.

**Decision**: Write business changes and outbox events in one database transaction. A background scheduler reads and publishes pending outbox events.

**Consequences**:
- Events are never lost even if the application crashes after committing
- Consumers must be idempotent because the outbox may publish a message more than once
- Adds polling latency (up to 500ms by default)
