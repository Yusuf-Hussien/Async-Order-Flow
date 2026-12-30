locals {
  managed_databases = var.is_localstack ? {} : var.databases
}

resource "aws_db_subnet_group" "main" {
  count = var.is_localstack ? 0 : 1

  name       = "${var.environment}-orderflow-databases"
  subnet_ids = var.subnet_ids

  tags = {
    Name = "${var.environment}-orderflow-databases"
  }
}

resource "random_password" "database" {
  for_each = local.managed_databases

  length           = 24
  special          = true
  override_special = "!#$%&*()-_=+[]{}?"
}

resource "aws_ssm_parameter" "database_password" {
  for_each = var.databases

  name        = each.value.ssm_path
  description = "Database password for ${each.key}"
  type        = var.is_localstack ? "String" : "SecureString"
  value = var.is_localstack ? var.local_database_passwords[each.key] : (
    random_password.database[each.key].result
  )

  tags = {
    Service = each.key
  }
}

resource "aws_db_instance" "database" {
  for_each = local.managed_databases

  identifier              = "${var.environment}-orderflow-${each.key}"
  engine                  = "postgres"
  engine_version          = var.postgres_version
  instance_class          = var.db_instance_class
  allocated_storage       = 20
  storage_type            = "gp3"
  db_name                 = each.value.name
  username                = each.value.username
  password                = random_password.database[each.key].result
  db_subnet_group_name    = aws_db_subnet_group.main[0].name
  vpc_security_group_ids  = [var.db_sg_id]
  publicly_accessible     = false
  multi_az                = false
  backup_retention_period = var.environment == "prod" ? 7 : 0
  deletion_protection     = var.environment == "prod"
  skip_final_snapshot     = var.environment != "prod"
  final_snapshot_identifier = var.environment == "prod" ? (
    "${var.environment}-orderflow-${each.key}-final"
  ) : null

  tags = {
    Name    = "${var.environment}-orderflow-${each.key}"
    Service = each.key
  }
}
