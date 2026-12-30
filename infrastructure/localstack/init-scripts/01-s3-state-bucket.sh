#!/bin/bash
set -euo pipefail

if ! awslocal s3api head-bucket --bucket orderflow-tfstate >/dev/null 2>&1; then
  awslocal s3api create-bucket \
    --bucket orderflow-tfstate \
    --region us-east-1
fi

awslocal s3api put-bucket-versioning \
  --bucket orderflow-tfstate \
  --versioning-configuration Status=Enabled
