environment         = "localstack"
aws_region          = "us-east-1"
localstack_endpoint = "http://localhost:4566"

vpc_cidr           = "10.0.0.0/16"
availability_zones = ["us-east-1a", "us-east-1b"]

kafka_version         = "3.6.0"
kafka_instance_type   = "kafka.t3.small"
kafka_broker_count    = 2
local_kafka_bootstrap = "kafka:9092"

postgres_version  = "16.3"
db_instance_class = "db.t3.micro"
local_database_endpoints = {
  order        = "jdbc:postgresql://order-db:5432/orderdb"
  inventory    = "jdbc:postgresql://inventory-db:5432/inventorydb"
  notification = "jdbc:postgresql://notification-db:5432/notificationdb"
}
local_database_passwords = {
  order        = "orderpass"
  inventory    = "inventorypass"
  notification = "notificationpass"
}

order_image        = "orderflow/order-service:latest"
inventory_image    = "orderflow/inventory-service:latest"
notification_image = "orderflow/notification-service:latest"

order_cpu           = 256
order_memory        = 512
inventory_cpu       = 256
inventory_memory    = 512
notification_cpu    = 256
notification_memory = 512
desired_count       = 0
log_retention_days  = 1
