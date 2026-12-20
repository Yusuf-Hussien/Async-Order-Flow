package com.orderflow.order.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

@Repository
public class ProcessedEventRepository {

    private final JdbcTemplate jdbcTemplate;

    public ProcessedEventRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Attempts to record the event as processed.
     *
     * @return {@code true} if the event was newly inserted (not a duplicate),
     *         {@code false} if it was already present.
     */
    public boolean tryInsert(UUID eventId) {
        int rows = jdbcTemplate.update(
                "INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?) ON CONFLICT DO NOTHING",
                eventId.toString(), Timestamp.from(Instant.now()));
        return rows > 0;
    }
}
