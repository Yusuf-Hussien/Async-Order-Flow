package com.orderflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "inventory")
@Getter
@Setter
@NoArgsConstructor
public class Inventory {

  @Id
  @Column(name = "product_id")
  private String productId;

  @Column(name = "available_quantity", nullable = false)
  private int availableQuantity;

  @Column(name = "updated_at")
  private Instant updatedAt;
}
