resource "aws_msk_cluster" "main" {
  count = var.is_localstack ? 0 : 1

  cluster_name           = "${var.environment}-orderflow-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.kafka_broker_count

  broker_node_group_info {
    instance_type   = var.kafka_instance_type
    client_subnets  = var.subnet_ids
    security_groups = [var.kafka_sg_id]

    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"
      in_cluster    = true
    }
  }

  enhanced_monitoring = "DEFAULT"

  tags = {
    Name = "${var.environment}-orderflow-kafka"
  }
}
