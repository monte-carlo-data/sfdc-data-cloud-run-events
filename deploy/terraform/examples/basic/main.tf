# Deploys the collector from a GitHub release. Copy this file, fill in the values, then run
# terraform init and terraform apply. See docs/deployment.md.

provider "aws" {
  region = "us-east-1"
}

module "sfdc_run_events" {
  source = "github.com/monte-carlo-data/sfdc-data-cloud-run-events//deploy/terraform?ref=v0.2.0"

  package_version = "0.2.0"
  architecture    = "arm64"
  # From sfdc-run-events-0.2.0-arm64.zip.sha256 on the release page.
  package_sha256 = "0000000000000000000000000000000000000000000000000000000000000000"

  salesforce_secret_arn          = "arn:aws:secretsmanager:us-east-1:111122223333:secret:example/salesforce-AbCdEf"
  monte_carlo_secret_arn         = "arn:aws:secretsmanager:us-east-1:111122223333:secret:example/monte-carlo-AbCdEf"
  monte_carlo_etl_container_uuid = "00000000-0000-0000-0000-000000000000"
}

output "function_name" {
  value = module.sfdc_run_events.function_name
}
