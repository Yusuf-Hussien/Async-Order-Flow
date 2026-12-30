output "endpoints" {
  description = "JDBC URLs keyed by service database name."
  value = var.is_localstack ? var.local_database_endpoints : {
    for name, database in aws_db_instance.database :
    name => "jdbc:postgresql://${database.address}:${database.port}/${database.db_name}"
  }
}

output "instance_ids" {
  value = var.is_localstack ? {} : {
    for name, database in aws_db_instance.database : name => database.id
  }
}
