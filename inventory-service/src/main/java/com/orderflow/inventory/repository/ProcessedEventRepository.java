package com.orderflow.inventory.repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class ProcessedEventRepository {

  private final JdbcTemplate jdbcTemplate;

  /**
   * Attempts to record the event as processed. Returns {@code true} if the row was inserted
   * (first time seeing this event), {@code false} if it was a duplicate.
   */
  public boolean tryInsert(UUID eventId) {
    int rows =
        jdbcTemplate.update(
            "INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?) ON CONFLICT DO NOTHING",
            eventId.toString(),
            Timestamp.from(Instant.now()));
    return rows > 0;
  }
}
