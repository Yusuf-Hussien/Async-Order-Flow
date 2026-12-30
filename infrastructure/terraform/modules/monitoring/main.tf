resource "aws_sns_topic" "alarms" {
  name = "${var.environment}-orderflow-alarms"

  tags = {
    Name = "${var.environment}-orderflow-alarms"
  }
}

resource "aws_cloudwatch_log_metric_filter" "errors" {
  for_each = var.service_names

  name           = "${var.environment}-orderflow-${each.key}-errors"
  pattern        = "?ERROR ?Exception"
  log_group_name = var.log_group_names[each.key]

  metric_transformation {
    name          = "ErrorCount"
    namespace     = "OrderFlow/${var.environment}/${each.key}"
    value         = "1"
    default_value = "0"
    unit          = "Count"
  }
}

resource "aws_cloudwatch_metric_alarm" "cpu_high" {
  for_each = var.service_names

  alarm_name          = "${var.environment}-orderflow-${each.key}-cpu-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "CPUUtilization"
  namespace           = "AWS/ECS"
  period              = 60
  statistic           = "Average"
  threshold           = 80
  treat_missing_data  = "notBreaching"
  alarm_description   = "ECS CPU utilization exceeded 80% for ${each.key}."

  dimensions = {
    ClusterName = var.ecs_cluster_name
    ServiceName = each.value
  }

  alarm_actions = [aws_sns_topic.alarms.arn]

  tags = {
    Service = each.key
  }
}

resource "aws_cloudwatch_metric_alarm" "errors" {
  for_each = var.service_names

  alarm_name          = "${var.environment}-orderflow-${each.key}-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ErrorCount"
  namespace           = "OrderFlow/${var.environment}/${each.key}"
  period              = 60
  statistic           = "Sum"
  threshold           = 10
  treat_missing_data  = "notBreaching"
  alarm_description   = "More than 10 error log entries in one minute for ${each.key}."
  alarm_actions       = [aws_sns_topic.alarms.arn]

  depends_on = [aws_cloudwatch_log_metric_filter.errors]

  tags = {
    Service = each.key
  }
}

resource "aws_cloudwatch_metric_alarm" "database_connections" {
  count = var.is_localstack ? 0 : 1

  alarm_name          = "${var.environment}-orderflow-rds-connections"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "DatabaseConnections"
  namespace           = "AWS/RDS"
  period              = 60
  statistic           = "Average"
  threshold           = 80
  treat_missing_data  = "notBreaching"
  alarm_description   = "RDS connection count exceeded 80."
  alarm_actions       = [aws_sns_topic.alarms.arn]
}
