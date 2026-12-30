variable "environment" {
  type = string
}

variable "subnet_ids" {
  type = list(string)
}

variable "db_sg_id" {
  type = string
}

variable "postgres_version" {
  type = string
}

variable "db_instance_class" {
  type = string
}

variable "is_localstack" {
  type    = bool
  default = false
}

variable "databases" {
  type = map(object({
    name     = string
    username = string
    ssm_path = string
  }))
}

variable "local_database_endpoints" {
  type = map(string)
}

variable "local_database_passwords" {
  type      = map(string)
  sensitive = true
}
