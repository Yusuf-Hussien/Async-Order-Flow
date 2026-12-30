environment         = "prod"
aws_region          = "us-east-1"
localstack_endpoint = ""

vpc_cidr           = "10.1.0.0/16"
availability_zones = ["us-east-1a", "us-east-1b", "us-east-1c"]

kafka_version       = "3.6.0"
kafka_instance_type = "kafka.m5.large"
kafka_broker_count  = 3

postgres_version  = "16.3"
db_instance_class = "db.t3.small"

# Replace these with the image URIs pushed to the ECR repositories.
order_image        = "replace-with-ecr-uri/order-service:latest"
inventory_image    = "replace-with-ecr-uri/inventory-service:latest"
notification_image = "replace-with-ecr-uri/notification-service:latest"

order_cpu           = 1024
order_memory        = 2048
inventory_cpu       = 1024
inventory_memory    = 2048
notification_cpu    = 512
notification_memory = 1024
desired_count       = 2
log_retention_days  = 30
