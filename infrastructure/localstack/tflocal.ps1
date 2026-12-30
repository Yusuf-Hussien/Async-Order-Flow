param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("init", "plan", "apply", "destroy", "output")]
    [string] $Command,

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]] $TerraformArgs
)

$ErrorActionPreference = "Stop"

$env:AWS_ACCESS_KEY_ID = "test"
$env:AWS_SECRET_ACCESS_KEY = "test"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:AWS_ENDPOINT_URL = "http://localhost:4566"

$terraformRoot = Join-Path $PSScriptRoot "..\terraform"
$localBackend = Join-Path $terraformRoot "environments\localstack\backend.hcl"
$localVariables = Join-Path $terraformRoot "environments\localstack\terraform.tfvars"

Push-Location $terraformRoot
try {
    if ($Command -eq "init") {
        $arguments = @(
            "init",
            "-backend-config=$localBackend",
            "-reconfigure"
        ) + $TerraformArgs
    } else {
        $arguments = @(
            $Command,
            "-var-file=$localVariables"
        ) + $TerraformArgs
    }

    & terraform @arguments
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
