variable "environment" {
  type = string
}

variable "is_localstack" {
  type    = bool
  default = false
}

variable "ecs_cluster_name" {
  type = string
}

variable "service_names" {
  type = map(string)
}

variable "log_group_names" {
  type = map(string)
}
