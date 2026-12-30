locals {
  services = {
    order = {
      image    = var.order_image
      port     = 8081
      cpu      = var.order_cpu
      memory   = var.order_memory
      database = "order"
      public   = true
    }
    inventory = {
      image    = var.inventory_image
      port     = 8082
      cpu      = var.inventory_cpu
      memory   = var.inventory_memory
      database = "inventory"
      public   = false
    }
    notification = {
      image    = var.notification_image
      port     = 8083
      cpu      = var.notification_cpu
      memory   = var.notification_memory
      database = "notification"
      public   = false
    }
  }
}

resource "aws_ecr_repository" "service" {
  for_each = local.services

  name                 = "${var.environment}/orderflow-${each.key}"
  image_tag_mutability = var.is_localstack ? "MUTABLE" : "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = !var.is_localstack
  }

  tags = {
    Service = each.key
  }
}

resource "aws_ecs_cluster" "main" {
  name = "${var.environment}-orderflow"

  setting {
    name  = "containerInsights"
    value = var.is_localstack ? "disabled" : "enabled"
  }

  tags = {
    Name = "${var.environment}-orderflow"
  }
}

resource "aws_ecs_cluster_capacity_providers" "fargate" {
  count = var.is_localstack ? 0 : 1

  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]

  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
    base              = 1
  }
}

resource "aws_iam_role" "execution" {
  name = "${var.environment}-orderflow-execution"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "sts:AssumeRole"
      Principal = {
        Service = "ecs-tasks.amazonaws.com"
      }
    }]
  })

  tags = {
    Name = "${var.environment}-orderflow-execution"
  }
}

resource "aws_iam_role_policy" "execution" {
  name = "${var.environment}-orderflow-execution"
  role = aws_iam_role.execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "ecr:GetAuthorizationToken",
          "ecr:BatchCheckLayerAvailability",
          "ecr:GetDownloadUrlForLayer",
          "ecr:BatchGetImage"
        ]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${var.aws_region}:*:log-group:/ecs/${var.environment}/orderflow-*:*"
      },
      {
        Effect = "Allow"
        Action = [
          "ssm:GetParameter",
          "ssm:GetParameters"
        ]
        Resource = "arn:aws:ssm:${var.aws_region}:*:parameter/orderflow/${var.environment}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt"]
        Resource = "*"
        Condition = {
          StringEquals = {
            "kms:ViaService" = "ssm.${var.aws_region}.amazonaws.com"
          }
        }
      }
    ]
  })
}

resource "aws_iam_role" "task" {
  name = "${var.environment}-orderflow-task"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "sts:AssumeRole"
      Principal = {
        Service = "ecs-tasks.amazonaws.com"
      }
    }]
  })

  tags = {
    Name = "${var.environment}-orderflow-task"
  }
}

resource "aws_cloudwatch_log_group" "service" {
  for_each = local.services

  name              = "/ecs/${var.environment}/orderflow-${each.key}"
  retention_in_days = var.log_retention_days

  tags = {
    Service = each.key
  }
}

resource "aws_ecs_task_definition" "service" {
  for_each = local.services

  family                   = "${var.environment}-orderflow-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  container_definitions = jsonencode([{
    name      = "orderflow-${each.key}"
    image     = each.value.image
    essential = true

    portMappings = [{
      containerPort = each.value.port
      protocol      = "tcp"
    }]

    environment = [
      {
        name  = "KAFKA_BOOTSTRAP_SERVERS"
        value = var.kafka_bootstrap
      },
      {
        name  = "DB_URL"
        value = var.database_endpoints[each.value.database]
      },
      {
        name  = "DB_USER"
        value = var.database_usernames[each.value.database]
      }
    ]

    secrets = [{
      name      = "DB_PASSWORD"
      valueFrom = var.database_passwords[each.value.database]
    }]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.service[each.key].name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ecs"
      }
    }

    healthCheck = {
      command     = ["CMD-SHELL", "wget -qO- http://localhost:${each.value.port}/actuator/health || exit 1"]
      interval    = 30
      timeout     = 10
      retries     = 3
      startPeriod = 60
    }
  }])

  depends_on = [aws_iam_role_policy.execution]

  tags = {
    Service = each.key
  }
}

resource "aws_lb" "order" {
  count = var.is_localstack ? 0 : 1

  name               = "${var.environment}-orderflow"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [var.alb_sg_id]
  subnets            = var.public_subnet_ids

  tags = {
    Name = "${var.environment}-orderflow"
  }
}

resource "aws_lb_target_group" "order" {
  count = var.is_localstack ? 0 : 1

  name        = "${var.environment}-orderflow-order"
  port        = 8081
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/actuator/health"
    matcher             = "200"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = {
    Service = "order"
  }
}

resource "aws_lb_listener" "order" {
  count = var.is_localstack ? 0 : 1

  load_balancer_arn = aws_lb.order[0].arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.order[0].arn
  }
}

resource "aws_ecs_service" "service" {
  for_each = local.services

  name            = "${var.environment}-orderflow-${each.key}"
  cluster         = aws_ecs_cluster.main.arn
  task_definition = aws_ecs_task_definition.service[each.key].arn
  desired_count   = var.is_localstack ? 0 : var.desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = each.value.public ? var.public_subnet_ids : var.private_subnet_ids
    security_groups  = [var.ecs_sg_id]
    assign_public_ip = each.value.public
  }

  dynamic "load_balancer" {
    for_each = !var.is_localstack && each.value.public ? [1] : []

    content {
      target_group_arn = aws_lb_target_group.order[0].arn
      container_name   = "orderflow-${each.key}"
      container_port   = each.value.port
    }
  }

  depends_on = [aws_lb_listener.order]

  tags = {
    Service = each.key
  }
}
