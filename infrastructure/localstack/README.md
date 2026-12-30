# LocalStack and Terraform

## What runs locally

The existing `infrastructure/docker-compose.yml` remains unchanged and runs the
OrderFlow services, Kafka, and PostgreSQL. LocalStack runs separately and
provides AWS API simulation for Terraform-managed VPC, ECS, IAM, ECR, SSM, SNS,
and CloudWatch resources.

LocalStack Community does not provide production MSK or RDS data planes. The
local Terraform environment therefore uses the Kafka and PostgreSQL containers
for application endpoints and does not create MSK or RDS instances. ECS
services are registered with desired count zero; the Spring services continue
to run through Compose.

## Prerequisites

- Docker Desktop with the Linux container engine
- Terraform 1.7 or later

## Start the local environment

From the repository root, first start the existing app stack. If needed, copy
`infrastructure/.env.example` to `infrastructure/.env` and adjust local values.

```powershell
docker compose -f infrastructure\docker-compose.yml up -d
docker compose -f infrastructure\localstack\docker-compose.localstack.yml up -d
```

Wait for `orderflow-localstack` to become healthy. Its ready script creates a
versioned S3 bucket for Terraform state.

Initialize Terraform, then review and apply the plan:

```powershell
.\infrastructure\localstack\tflocal.ps1 init
.\infrastructure\localstack\tflocal.ps1 plan
.\infrastructure\localstack\tflocal.ps1 apply
```

The local AWS provider uses dummy credentials and sends requests to
`http://localhost:4566`. Terraform state is stored in the LocalStack S3 bucket.
The `localstack` environment values are in
`infrastructure/terraform/environments/localstack/terraform.tfvars`.

## Production environment

The `prod` environment targets real AWS. Before using it:

1. Replace the state bucket value in `environments/prod/backend.hcl` with a
   globally unique S3 bucket name.
2. Create the S3 state bucket and DynamoDB lock table.
3. Replace the sample image URIs in `environments/prod/terraform.tfvars` with
   images pushed to the ECR repositories.
4. Configure AWS credentials with your normal AWS profile or environment.

Run Terraform from `infrastructure/terraform` and explicitly select the
production backend and variables:

```powershell
terraform init -reconfigure -backend-config=environments/prod/backend.hcl
terraform plan -var-file=environments/prod/terraform.tfvars
terraform apply -var-file=environments/prod/terraform.tfvars
```

Production applies create billable AWS resources. Review every plan before
applying.

## Tear down local resources

Destroy Terraform-managed LocalStack resources before stopping the sidecar:

```powershell
.\infrastructure\localstack\tflocal.ps1 destroy
docker compose -f infrastructure\localstack\docker-compose.localstack.yml down
docker compose -f infrastructure\docker-compose.yml down
```

The named LocalStack data volume is retained by `down`; use `down -v` only when
you intentionally want to erase LocalStack state.
