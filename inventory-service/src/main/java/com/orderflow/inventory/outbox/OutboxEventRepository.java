package com.orderflow.inventory.outbox;

import com.orderflow.inventory.domain.OutboxEvent;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

  @Query(
      value =
          "SELECT * FROM outbox_events WHERE status = 'PENDING'"
              + " ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<OutboxEvent> findPendingEventsForUpdate();
}
