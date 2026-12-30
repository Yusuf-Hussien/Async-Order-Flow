terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.50"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  backend "s3" {}
}

provider "aws" {
  region = var.aws_region

  access_key                  = var.localstack_endpoint != "" ? "test" : null
  secret_key                  = var.localstack_endpoint != "" ? "test" : null
  skip_credentials_validation = var.localstack_endpoint != ""
  skip_metadata_api_check     = var.localstack_endpoint != ""
  skip_requesting_account_id  = var.localstack_endpoint != ""
  skip_region_validation      = var.localstack_endpoint != ""
  s3_use_path_style           = var.localstack_endpoint != ""

  dynamic "endpoints" {
    for_each = var.localstack_endpoint != "" ? [var.localstack_endpoint] : []

    content {
      cloudwatch     = endpoints.value
      cloudwatchlogs = endpoints.value
      ec2            = endpoints.value
      ecr            = endpoints.value
      ecs            = endpoints.value
      iam            = endpoints.value
      kafka          = endpoints.value
      rds            = endpoints.value
      s3             = endpoints.value
      sns            = endpoints.value
      ssm            = endpoints.value
      sts            = endpoints.value
    }
  }

  default_tags {
    tags = local.common_tags
  }
}

module "networking" {
  source = "./modules/networking"

  environment        = var.environment
  vpc_cidr           = var.vpc_cidr
  availability_zones = var.availability_zones
  is_localstack      = var.localstack_endpoint != ""
}

module "kafka" {
  source = "./modules/kafka"

  environment         = var.environment
  subnet_ids          = module.networking.private_subnet_ids
  kafka_sg_id         = module.networking.kafka_sg_id
  kafka_version       = var.kafka_version
  kafka_instance_type = var.kafka_instance_type
  kafka_broker_count  = var.kafka_broker_count
  is_localstack       = var.localstack_endpoint != ""
  local_bootstrap     = var.local_kafka_bootstrap
}

module "database" {
  source = "./modules/database"

  environment              = var.environment
  subnet_ids               = module.networking.private_subnet_ids
  db_sg_id                 = module.networking.db_sg_id
  postgres_version         = var.postgres_version
  db_instance_class        = var.db_instance_class
  is_localstack            = var.localstack_endpoint != ""
  databases                = local.databases
  local_database_endpoints = var.local_database_endpoints
  local_database_passwords = var.local_database_passwords
}

module "ecs" {
  source = "./modules/ecs"

  environment        = var.environment
  vpc_id             = module.networking.vpc_id
  public_subnet_ids  = module.networking.public_subnet_ids
  private_subnet_ids = module.networking.private_subnet_ids
  ecs_sg_id          = module.networking.ecs_sg_id
  alb_sg_id          = module.networking.alb_sg_id
  aws_region         = var.aws_region
  is_localstack      = var.localstack_endpoint != ""

  kafka_bootstrap    = module.kafka.bootstrap_brokers
  database_endpoints = module.database.endpoints
  database_usernames = { for name, db in local.databases : name => db.username }
  database_passwords = { for name, db in local.databases : name => db.ssm_path }

  order_image         = var.order_image
  inventory_image     = var.inventory_image
  notification_image  = var.notification_image
  order_cpu           = var.order_cpu
  order_memory        = var.order_memory
  inventory_cpu       = var.inventory_cpu
  inventory_memory    = var.inventory_memory
  notification_cpu    = var.notification_cpu
  notification_memory = var.notification_memory
  desired_count       = var.desired_count
  log_retention_days  = var.log_retention_days
}

module "monitoring" {
  source = "./modules/monitoring"

  environment      = var.environment
  is_localstack    = var.localstack_endpoint != ""
  ecs_cluster_name = module.ecs.cluster_name
  service_names    = module.ecs.service_names
  log_group_names  = module.ecs.log_group_names
}
