package com.orderflow.inventory.outbox;

import com.orderflow.inventory.domain.OutboxEvent;
import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Slf4j
@RequiredArgsConstructor
public class OutboxPublisher {

  private final OutboxEventRepository outboxEventRepository;
  private final KafkaTemplate<String, Object> kafkaTemplate;

  /**
   * Polls for PENDING outbox events every 500 ms, sends them to Kafka and marks them PUBLISHED.
   * Uses {@code FOR UPDATE SKIP LOCKED} so multiple pods never double-send the same row.
   */
  @Scheduled(fixedDelay = 500)
  @Transactional
  public void publishPendingEvents() {
    List<OutboxEvent> pending = outboxEventRepository.findPendingEventsForUpdate();
    if (pending.isEmpty()) {
      return;
    }

    log.debug("Publishing {} outbox events", pending.size());
    for (OutboxEvent event : pending) {
      try {
        kafkaTemplate
            .send(event.getTopic(), event.getMessageKey(), event.getPayload())
            .whenComplete(
                (result, ex) -> {
                  if (ex != null) {
                    log.error(
                        "Failed to publish outbox event {} to topic {}: {}",
                        event.getId(),
                        event.getTopic(),
                        ex.getMessage());
                  } else {
                    log.debug(
                        "Published outbox event {} to {}",
                        event.getId(),
                        event.getTopic());
                  }
                });
        event.setStatus("PUBLISHED");
        event.setPublishedAt(Instant.now());
      } catch (Exception e) {
        log.error("Error sending outbox event {}: {}", event.getId(), e.getMessage(), e);
      }
    }

    outboxEventRepository.saveAll(pending);
  }
}
