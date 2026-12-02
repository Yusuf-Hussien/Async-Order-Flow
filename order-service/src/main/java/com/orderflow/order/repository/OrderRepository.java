package com.orderflow.order.repository;

import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    Optional<Order> findByIdempotencyKey(String key);

    Page<Order> findByStatus(OrderStatus status, Pageable pageable);

    @Modifying
    @Query("UPDATE Order o SET o.status = :status, o.rejectionReason = :reason, o.updatedAt = :now " +
           "WHERE o.id = :id AND o.status = 'PENDING'")
    int updateStatusIfPending(
            @Param("id") UUID id,
            @Param("status") OrderStatus status,
            @Param("reason") String reason,
            @Param("now") Instant now);

    @Modifying
    @Query("UPDATE Order o SET o.status = :status, o.updatedAt = :now " +
           "WHERE o.id = :id AND o.status = 'PENDING'")
    int updateStatusIfPending(
            @Param("id") UUID id,
            @Param("status") OrderStatus status,
            @Param("now") Instant now);
}
