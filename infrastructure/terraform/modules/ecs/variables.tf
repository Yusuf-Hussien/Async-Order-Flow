variable "environment" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "public_subnet_ids" {
  type = list(string)
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "ecs_sg_id" {
  type = string
}

variable "alb_sg_id" {
  type = string
}

variable "aws_region" {
  type = string
}

variable "is_localstack" {
  type    = bool
  default = false
}

variable "kafka_bootstrap" {
  type = string
}

variable "database_endpoints" {
  type = map(string)
}

variable "database_usernames" {
  type = map(string)
}

variable "database_passwords" {
  type = map(string)
}

variable "order_image" {
  type = string
}

variable "inventory_image" {
  type = string
}

variable "notification_image" {
  type = string
}

variable "order_cpu" {
  type = number
}

variable "order_memory" {
  type = number
}

variable "inventory_cpu" {
  type = number
}

variable "inventory_memory" {
  type = number
}

variable "notification_cpu" {
  type = number
}

variable "notification_memory" {
  type = number
}

variable "desired_count" {
  type = number
}

variable "log_retention_days" {
  type = number
}
