variable "environment" {
  description = "Deployment environment."
  type        = string

  validation {
    condition     = contains(["localstack", "prod"], var.environment)
    error_message = "environment must be localstack or prod."
  }
}

variable "aws_region" {
  description = "AWS region for provisioned resources."
  type        = string
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  description = "Set to the LocalStack gateway URL for local simulation; empty uses AWS."
  type        = string
  default     = ""
}

variable "vpc_cidr" {
  description = "CIDR range for the OrderFlow VPC."
  type        = string
  default     = "10.0.0.0/16"
}

variable "availability_zones" {
  description = "Availability zones for public and private subnets."
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b"]

  validation {
    condition     = length(var.availability_zones) >= 2
    error_message = "At least two availability zones are required for MSK and RDS."
  }
}

variable "kafka_version" {
  type    = string
  default = "3.6.0"
}

variable "kafka_instance_type" {
  type    = string
  default = "kafka.t3.small"
}

variable "kafka_broker_count" {
  type    = number
  default = 2
}

variable "local_kafka_bootstrap" {
  description = "Compose Kafka hostname used when LocalStack does not provide MSK."
  type        = string
  default     = "kafka:9092"
}

variable "postgres_version" {
  type    = string
  default = "16.3"
}

variable "db_instance_class" {
  type    = string
  default = "db.t3.micro"
}

variable "local_database_endpoints" {
  description = "JDBC URLs for the Compose PostgreSQL containers."
  type        = map(string)
  default = {
    order        = "jdbc:postgresql://order-db:5432/orderdb"
    inventory    = "jdbc:postgresql://inventory-db:5432/inventorydb"
    notification = "jdbc:postgresql://notification-db:5432/notificationdb"
  }
}

variable "local_database_passwords" {
  description = "Non-production passwords used only in the LocalStack SSM simulation."
  type        = map(string)
  sensitive   = true
  default = {
    order        = "orderpass"
    inventory    = "inventorypass"
    notification = "notificationpass"
  }
}

variable "order_image" {
  type    = string
  default = "orderflow/order-service:latest"
}

variable "inventory_image" {
  type    = string
  default = "orderflow/inventory-service:latest"
}

variable "notification_image" {
  type    = string
  default = "orderflow/notification-service:latest"
}

variable "order_cpu" {
  type    = number
  default = 512
}

variable "order_memory" {
  type    = number
  default = 1024
}

variable "inventory_cpu" {
  type    = number
  default = 512
}

variable "inventory_memory" {
  type    = number
  default = 1024
}

variable "notification_cpu" {
  type    = number
  default = 256
}

variable "notification_memory" {
  type    = number
  default = 512
}

variable "desired_count" {
  description = "Desired task count; localstack defaults to zero because app services run in Compose."
  type        = number
  default     = 1
}

variable "log_retention_days" {
  type    = number
  default = 7
}
