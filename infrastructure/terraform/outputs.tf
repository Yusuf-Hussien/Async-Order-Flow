output "vpc_id" {
  description = "ID of the provisioned VPC."
  value       = module.networking.vpc_id
}

output "kafka_bootstrap_brokers" {
  description = "MSK broker endpoints or the Compose Kafka address for localstack."
  value       = module.kafka.bootstrap_brokers
}

output "database_endpoints" {
  description = "JDBC endpoints for the three service databases."
  value       = module.database.endpoints
}

output "ecs_cluster_name" {
  description = "ECS cluster name."
  value       = module.ecs.cluster_name
}

output "order_service_url" {
  description = "Order API URL."
  value       = module.ecs.order_service_url
}

output "alarm_topic_arn" {
  description = "SNS topic receiving CloudWatch alarm notifications."
  value       = module.monitoring.alarm_topic_arn
}
