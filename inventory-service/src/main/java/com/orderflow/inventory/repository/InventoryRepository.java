package com.orderflow.inventory.repository;

import com.orderflow.inventory.domain.Inventory;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface InventoryRepository extends JpaRepository<Inventory, String> {

  @Modifying
  @Query(
      value =
          "UPDATE inventory SET available_quantity = available_quantity - :quantity,"
              + " updated_at = now()"
              + " WHERE product_id = :productId AND available_quantity >= :quantity",
      nativeQuery = true)
  int decrementIfAvailable(
      @Param("productId") String productId, @Param("quantity") int quantity);

  @Query("SELECT i FROM Inventory i WHERE i.productId IN :productIds")
  List<Inventory> findByProductIds(@Param("productIds") List<String> productIds);
}
