output "cluster_arn" {
  value = var.is_localstack ? null : aws_msk_cluster.main[0].arn
}

output "bootstrap_brokers" {
  value = var.is_localstack ? var.local_bootstrap : aws_msk_cluster.main[0].bootstrap_brokers
}
