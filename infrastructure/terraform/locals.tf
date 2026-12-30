locals {
  project = "orderflow"

  common_tags = {
    Project     = local.project
    Environment = var.environment
    ManagedBy   = "terraform"
  }

  databases = {
    order = {
      name     = "orderdb"
      username = "orderuser"
      ssm_path = "/orderflow/${var.environment}/order-db/password"
    }
    inventory = {
      name     = "inventorydb"
      username = "inventoryuser"
      ssm_path = "/orderflow/${var.environment}/inventory-db/password"
    }
    notification = {
      name     = "notificationdb"
      username = "notificationuser"
      ssm_path = "/orderflow/${var.environment}/notification-db/password"
    }
  }
}
