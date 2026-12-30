package com.orderflow.notification.repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ProcessedEventRepository {

  private final JdbcTemplate jdbcTemplate;

  public ProcessedEventRepository(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  public boolean tryInsert(UUID eventId) {
    int rows =
        jdbcTemplate.update(
            "INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?) ON CONFLICT DO NOTHING",
            eventId.toString(),
            Timestamp.from(Instant.now()));
    return rows > 0;
  }
}
