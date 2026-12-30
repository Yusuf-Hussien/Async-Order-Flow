output "cluster_name" {
  value = aws_ecs_cluster.main.name
}

output "service_names" {
  value = { for name, service in aws_ecs_service.service : name => service.name }
}

output "log_group_names" {
  value = { for name, group in aws_cloudwatch_log_group.service : name => group.name }
}

output "ecr_urls" {
  value = { for name, repository in aws_ecr_repository.service : name => repository.repository_url }
}

output "order_service_url" {
  value = var.is_localstack ? "http://localhost:8081" : "http://${aws_lb.order[0].dns_name}"
}

output "execution_role_arn" {
  value = aws_iam_role.execution.arn
}
