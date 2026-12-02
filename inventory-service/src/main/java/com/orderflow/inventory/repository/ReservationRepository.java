package com.orderflow.inventory.repository;

import com.orderflow.inventory.domain.Reservation;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ReservationRepository extends JpaRepository<Reservation, UUID> {

  boolean existsByOrderId(UUID orderId);

  Optional<Reservation> findByOrderId(UUID orderId);
}
