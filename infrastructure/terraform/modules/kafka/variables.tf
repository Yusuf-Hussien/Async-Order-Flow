variable "environment" {
  type = string
}

variable "subnet_ids" {
  type = list(string)
}

variable "kafka_sg_id" {
  type = string
}

variable "kafka_version" {
  type = string
}

variable "kafka_instance_type" {
  type = string
}

variable "kafka_broker_count" {
  type = number
}

variable "is_localstack" {
  type    = bool
  default = false
}

variable "local_bootstrap" {
  type    = string
  default = "kafka:9092"
}
