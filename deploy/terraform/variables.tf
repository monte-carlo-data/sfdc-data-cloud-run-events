# Package

variable "package_version" {
  description = "Release to deploy, such as 1.2.3 (required, no default). With package_path unset, the module downloads this release's zip from GitHub."
  type        = string

  validation {
    condition     = can(regex("^\\d+\\.\\d+\\.\\d+([-.][0-9A-Za-z.]+)?$", var.package_version))
    error_message = "package_version must look like 1.2.3."
  }
}

variable "architecture" {
  description = "CPU architecture, arm64 (about 20% cheaper) or x86_64. Must match the zip."
  type        = string
  default     = "arm64"

  validation {
    condition     = contains(["arm64", "x86_64"], var.architecture)
    error_message = "architecture must be arm64 or x86_64."
  }
}

variable "package_sha256" {
  description = "Expected SHA-256 (hex) of the zip, from the release's .sha256 file or your own build. The module refuses a zip that does not match. Required unless package_path is set."
  type        = string
  default     = null

  validation {
    condition     = var.package_sha256 == null || can(regex("^[0-9a-f]{64}$", var.package_sha256))
    error_message = "package_sha256 must be 64 lowercase hex characters."
  }
}

variable "package_url" {
  description = "Where to download the zip from. Defaults to the GitHub release asset for package_version and architecture. Ignored when package_path is set."
  type        = string
  default     = null
}

variable "package_path" {
  description = "Path to a zip on the machine running Terraform (for example one you built). When set, nothing is downloaded."
  type        = string
  default     = null
}

# Credentials

variable "salesforce_secret_arn" {
  description = "Full ARN of the Secrets Manager secret with the Salesforce credentials (JWT Bearer or client credentials)."
  type        = string

  validation {
    condition     = can(regex("^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:\\d{12}:secret:.+-[A-Za-z0-9]{6}$", var.salesforce_secret_arn))
    error_message = "salesforce_secret_arn must be the full secret ARN, including the 6-character suffix."
  }
}

variable "salesforce_login_url" {
  description = "Salesforce login server the JWT is issued for. Use https://test.salesforce.com for a sandbox. Not used with client credentials."
  type        = string
  default     = "https://login.salesforce.com"

  validation {
    condition     = contains(["https://login.salesforce.com", "https://test.salesforce.com"], var.salesforce_login_url)
    error_message = "salesforce_login_url must be https://login.salesforce.com or https://test.salesforce.com."
  }
}

variable "monte_carlo_secret_arn" {
  description = "Full ARN of the Secrets Manager secret with the Monte Carlo ingestion key."
  type        = string

  validation {
    condition     = can(regex("^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:\\d{12}:secret:.+-[A-Za-z0-9]{6}$", var.monte_carlo_secret_arn))
    error_message = "monte_carlo_secret_arn must be the full secret ARN, including the 6-character suffix."
  }
}

variable "secrets_kms_key_arn" {
  description = "ARN of the customer managed KMS key that encrypts the two secrets. Leave null if they use the AWS managed key (aws/secretsmanager)."
  type        = string
  default     = null

  validation {
    condition     = var.secrets_kms_key_arn == null || try(length(var.secrets_kms_key_arn) > 0, false)
    error_message = "secrets_kms_key_arn must be a KMS key ARN or null, not an empty string."
  }
}

# Monte Carlo

variable "monte_carlo_etl_container_uuid" {
  description = "UUID of the Salesforce Data Cloud connection's ETL container in Monte Carlo: the uuid of the container with type SALESFORCE_DATA_CLOUD returned by the getEtlContainers API query (see \"Find the ETL container UUID\" in docs/deployment.md). Not the UUID shown on the integration's page: with that value Monte Carlo accepts the pushes but ignores every run."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$", var.monte_carlo_etl_container_uuid))
    error_message = "monte_carlo_etl_container_uuid must be a UUID."
  }
}

variable "monte_carlo_ingest_endpoint" {
  description = "Monte Carlo ingestion endpoint."
  type        = string
  default     = "https://integrations.getmontecarlo.com"

  validation {
    condition     = can(regex("^https://[^\\s/]+$", var.monte_carlo_ingest_endpoint))
    error_message = "monte_carlo_ingest_endpoint must be an https:// URL without a path."
  }
}

# Collector

variable "function_name" {
  description = "Name of the Lambda function and its schedule. Use a different name for each Salesforce org in the same account and region."
  type        = string
  default     = "mc-sfdc-run-events"

  validation {
    condition     = can(regex("^[A-Za-z0-9_-]{1,64}$", var.function_name))
    error_message = "function_name must be 1-64 letters, digits, hyphens or underscores."
  }
}

variable "schedule_enabled" {
  description = "false pauses the collector. When enabled again it continues from where it stopped."
  type        = bool
  default     = true
}

variable "job_refresh_seconds" {
  description = "How often the list of Data Cloud jobs is reloaded from Salesforce, in seconds."
  type        = number
  default     = 900

  validation {
    condition     = var.job_refresh_seconds >= 300
    error_message = "job_refresh_seconds must be at least 300."
  }
}

variable "token_check_after_silence_seconds" {
  description = "Check the Salesforce access token with one REST call once no events have arrived for this many seconds plus 30."
  type        = number
  default     = 120

  validation {
    condition     = var.token_check_after_silence_seconds >= 0
    error_message = "token_check_after_silence_seconds must be 0 or more."
  }
}

variable "token_check_interval_seconds" {
  description = "Check the Salesforce access token at most once per this many seconds plus 30 after the last check, login or job list refresh, whatever the events do. 0 never checks it; a token Salesforce stops accepting is then replaced at the next job list refresh."
  type        = number
  default     = 300

  validation {
    condition     = var.token_check_interval_seconds >= 0
    error_message = "token_check_interval_seconds must be 0 or more."
  }
}

variable "state_bucket_name" {
  description = "Existing S3 bucket for the collector's state. Leave null to create an encrypted, private bucket for it."
  type        = string
  default     = null

  validation {
    condition     = var.state_bucket_name == null || try(length(var.state_bucket_name) > 0, false)
    error_message = "state_bucket_name must be a bucket name or null, not an empty string."
  }
}

variable "state_prefix" {
  description = "Key prefix for the state objects. Must end with \"/\"."
  type        = string
  default     = "sfdc-run-events/"

  validation {
    condition     = can(regex("^[A-Za-z0-9!_.*()-][A-Za-z0-9!_.*()/-]*/$", var.state_prefix))
    error_message = "state_prefix must end with \"/\"."
  }
}

# Network

variable "subnet_ids" {
  description = "Ids of the subnets to run the function in, to place it in a VPC. The subnets need outbound internet access through a NAT gateway or similar; see \"Run it in a VPC\" in docs/deployment.md. Leave empty to run the function outside any VPC. Set together with security_group_ids."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = length(var.subnet_ids) <= 16 && alltrue([for id in var.subnet_ids : can(regex("^subnet-[0-9a-f]+$", id))])
    error_message = "subnet_ids must be at most 16 subnet ids (subnet-...)."
  }
}

variable "security_group_ids" {
  description = "Ids of the security groups for the function, when subnet_ids is set. They need no inbound rules; outbound they must allow HTTPS (443) and port 7443. Leave empty when subnet_ids is empty."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = length(var.security_group_ids) <= 5 && alltrue([for id in var.security_group_ids : can(regex("^sg-[0-9a-f]+$", id))])
    error_message = "security_group_ids must be at most 5 security group ids (sg-...)."
  }
}

variable "keep_vpc_permissions" {
  description = "Set to true in the apply that takes the function out of a VPC (subnet_ids and security_group_ids emptied), so its role keeps the EC2 network interface permissions Lambda needs to delete the function's interfaces. Remove it once they are gone; see \"Leave the VPC\" in docs/deployment.md. Changes nothing while the function is in a VPC."
  type        = bool
  default     = false
  nullable    = false
}

# Logs and alarms

variable "create_log_group" {
  description = "Create the /montecarlo/sfdc-run-events log group. Set to false for a second deployment in the same account and region; it then logs to the group the first one created, and stops logging if that deployment is destroyed (the function cannot create the group)."
  type        = bool
  default     = true
}

variable "log_retention_days" {
  description = "Days to keep the collector's logs."
  type        = number
  default     = 30

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be a value CloudWatch Logs accepts (1, 3, 5, 7, 14, 30, 60, 90, ...)."
  }
}

variable "push_stalled_alarm_seconds" {
  description = "The push-stalled alarm fires when a run has been waiting this long, in seconds, because Monte Carlo keeps refusing or failing the push."
  type        = number
  default     = 1800

  validation {
    condition     = var.push_stalled_alarm_seconds >= 300
    error_message = "push_stalled_alarm_seconds must be at least 300."
  }
}

variable "alarm_sns_topic_arn" {
  description = "SNS topic to notify when an alarm changes state. Leave null for no notification."
  type        = string
  default     = null

  validation {
    condition     = var.alarm_sns_topic_arn == null || try(length(var.alarm_sns_topic_arn) > 0, false)
    error_message = "alarm_sns_topic_arn must be an SNS topic ARN or null, not an empty string."
  }
}

variable "tags" {
  description = "Tags for every resource the module creates."
  type        = map(string)
  default     = {}
}

# Monte Carlo support access

variable "monte_carlo_agent_role_name" {
  description = "Name (not ARN) of the execution role of your Monte Carlo agent, if the agent runs in this account and region. When set, the role can read this collector's logs, so Monte Carlo support can read them through the agent. With the Monte Carlo agent Terraform module: module.<agent>.mcd_agent_execution_role.name. Leave null to grant nothing."
  type        = string
  default     = null

  validation {
    condition     = var.monte_carlo_agent_role_name == null || can(regex("^[A-Za-z0-9+=,.@_-]{1,64}$", var.monte_carlo_agent_role_name))
    error_message = "monte_carlo_agent_role_name must be a role name (the part after the last \"/\" of the role ARN), or null."
  }
}
