# Plan-only checks with mocked providers: no AWS account or credentials needed.
# Run with: terraform -chdir=deploy/terraform test

mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_region" {
    defaults = { region = "us-east-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "111122223333" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
}

mock_provider "external" {}

variables {
  package_version                = "1.2.3"
  package_path                   = "tests/empty.zip"
  salesforce_secret_arn          = "arn:aws:secretsmanager:us-east-1:111122223333:secret:example/salesforce-AbCdEf"
  monte_carlo_secret_arn         = "arn:aws:secretsmanager:us-east-1:111122223333:secret:example/monte-carlo-AbCdEf"
  monte_carlo_etl_container_uuid = "00000000-0000-0000-0000-000000000000"
}

run "defaults" {
  command = plan

  assert {
    condition     = aws_lambda_function.this.handler == "app.handler.handler" && aws_lambda_function.this.runtime == "python3.12"
    error_message = "handler or runtime changed"
  }
  assert {
    condition     = aws_lambda_function.this.memory_size == 512 && aws_lambda_function.this.timeout == 50
    error_message = "memory or timeout changed"
  }
  assert {
    condition     = aws_lambda_function.this.reserved_concurrent_executions == 1
    error_message = "reserved concurrency must be 1"
  }
  assert {
    condition     = aws_lambda_function.this.architectures == tolist(["arm64"])
    error_message = "arm64 must be the default"
  }
  assert {
    condition     = aws_scheduler_schedule.this.schedule_expression == "rate(1 minute)" && aws_scheduler_schedule.this.state == "ENABLED"
    error_message = "schedule must run every minute"
  }
  assert {
    condition     = aws_scheduler_schedule.this.target[0].retry_policy[0].maximum_retry_attempts == 0
    error_message = "schedule retries must be off"
  }
  assert {
    condition     = aws_lambda_function_event_invoke_config.this.maximum_retry_attempts == 0
    error_message = "async retries must be off"
  }
  assert {
    condition     = aws_lambda_function.this.logging_config[0].log_group == "/montecarlo/sfdc-run-events"
    error_message = "log group changed"
  }
  assert {
    condition     = length(aws_s3_bucket.state) == 1 && length(aws_cloudwatch_log_group.this) == 1
    error_message = "state bucket and log group must be created by default"
  }
  assert {
    condition     = aws_lambda_function.this.environment[0].variables["JOB_REFRESH_SECONDS"] == "900"
    error_message = "refresh interval default changed"
  }
  assert {
    condition     = aws_lambda_function.this.environment[0].variables["TOKEN_CHECK_AFTER_SILENCE_SECONDS"] == "120" && aws_lambda_function.this.environment[0].variables["TOKEN_CHECK_INTERVAL_SECONDS"] == "300"
    error_message = "token check defaults changed"
  }
  assert {
    condition     = aws_lambda_function.this.environment[0].variables["EVENT_TYPES"] == "data_stream,data_graph,search_index"
    error_message = "the deployment must read exactly the three documented channels"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.push_stalled.threshold == 1800 && aws_cloudwatch_log_metric_filter.push_stalled.metric_transformation[0].value == "$.extra.summary.oldest_unpushed_age_s"
    error_message = "push-stalled alarm must use the oldest unpushed age with a 30-minute default"
  }
  assert {
    condition     = strcontains(aws_cloudwatch_log_metric_filter.push_stalled.pattern, "($.extra.lambda_function = \"mc-sfdc-run-events\")")
    error_message = "push-stalled filter must count only this function's summary lines (shared log group)"
  }
  assert {
    condition     = length(data.external.package) == 0
    error_message = "a local package_path must not trigger a download"
  }
  assert {
    condition     = length(aws_iam_role_policy.agent_logs) == 0
    error_message = "no agent role given: nothing may be granted"
  }
  assert {
    condition     = length(aws_lambda_function.this.vpc_config) == 0
    error_message = "without subnets the function must run outside any VPC"
  }
  assert {
    condition     = length([for st in data.aws_iam_policy_document.function.statement : st if startswith(coalesce(st.sid, ""), "VpcNetworkInterfaces")]) == 0
    error_message = "without subnets the role must not get EC2 network interface statements"
  }
}

run "in_a_vpc" {
  command = plan

  variables {
    subnet_ids         = ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]
    security_group_ids = ["sg-0123456789abcdef0"]
  }

  assert {
    condition     = aws_lambda_function.this.vpc_config[0].subnet_ids == toset(["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]) && aws_lambda_function.this.vpc_config[0].security_group_ids == toset(["sg-0123456789abcdef0"])
    error_message = "the function must run in the given subnets and security groups"
  }
  assert {
    condition     = length([for st in data.aws_iam_policy_document.function.statement : st if st.sid == "VpcNetworkInterfaces" && contains(st.actions, "ec2:CreateNetworkInterface") && contains(st.actions, "ec2:DeleteNetworkInterface")]) == 1
    error_message = "in a VPC the role must be able to create and delete the function's network interfaces"
  }
  assert {
    condition = length([
      for st in data.aws_iam_policy_document.function.statement : st
      if st.sid == "VpcNetworkInterfacesNotFromCode" && st.effect == "Deny" && contains(st.actions, "ec2:CreateNetworkInterface") && contains(st.actions, "ec2:DetachNetworkInterface")
      && one(st.condition).test == "ArnEquals" && one(st.condition).variable == "lambda:SourceFunctionArn"
      && toset(one(st.condition).values) == toset(["arn:aws:lambda:us-east-1:111122223333:function:mc-sfdc-run-events"])
    ]) == 1
    error_message = "in a VPC the function's own code must be denied the EC2 network interface actions"
  }
}

run "in_a_vpc_keeping_the_ec2_permissions_changes_nothing" {
  command = plan

  variables {
    subnet_ids           = ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]
    security_group_ids   = ["sg-0123456789abcdef0"]
    keep_vpc_permissions = true
  }

  assert {
    condition     = aws_lambda_function.this.vpc_config[0].subnet_ids == toset(["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]) && aws_lambda_function.this.vpc_config[0].security_group_ids == toset(["sg-0123456789abcdef0"])
    error_message = "keep_vpc_permissions must not take the function out of its VPC"
  }
  assert {
    condition = sort([
      for st in data.aws_iam_policy_document.function.statement : st.sid
      if startswith(coalesce(st.sid, ""), "VpcNetworkInterfaces")
    ]) == sort(["VpcNetworkInterfaces", "VpcNetworkInterfacesNotFromCode"])
    error_message = "in a VPC keep_vpc_permissions must not add or repeat a statement"
  }
}

run "leaving_a_vpc_can_keep_the_ec2_permissions" {
  command = plan

  variables {
    keep_vpc_permissions = true
  }

  # Only a warning in a real plan or apply; terraform test counts it as a failure.
  expect_failures = [check.keep_vpc_permissions_is_temporary]

  assert {
    condition     = length(aws_lambda_function.this.vpc_config) == 0
    error_message = "keep_vpc_permissions must not keep the function in a VPC"
  }
  assert {
    condition = toset([
      for st in data.aws_iam_policy_document.function.statement : "${coalesce(st.effect, "Allow")} ${st.sid}"
      if startswith(coalesce(st.sid, ""), "VpcNetworkInterfaces")
    ]) == toset(["Allow VpcNetworkInterfaces", "Deny VpcNetworkInterfacesNotFromCode"])
    error_message = "with keep_vpc_permissions the role must keep both EC2 network interface statements"
  }
}

run "subnets_without_security_groups_are_refused" {
  command = plan

  variables {
    subnet_ids = ["subnet-0123456789abcdef0"]
  }

  expect_failures = [aws_lambda_function.this]
}

run "security_groups_without_subnets_are_refused" {
  command = plan

  variables {
    security_group_ids = ["sg-0123456789abcdef0"]
  }

  expect_failures = [aws_lambda_function.this]
}

run "subnet_arn_is_refused" {
  command = plan

  variables {
    subnet_ids         = ["arn:aws:ec2:us-east-1:111122223333:subnet/subnet-0123456789abcdef0"]
    security_group_ids = ["sg-0123456789abcdef0"]
  }

  expect_failures = [var.subnet_ids]
}

run "bad_security_group_id_is_refused" {
  command = plan

  variables {
    subnet_ids         = ["subnet-0123456789abcdef0"]
    security_group_ids = ["default"]
  }

  expect_failures = [var.security_group_ids]
}

run "agent_role_can_read_logs" {
  command = plan

  variables {
    monte_carlo_agent_role_name = "example-agent-ExecutionRole-AbCdEf"
  }

  assert {
    condition     = aws_iam_role_policy.agent_logs[0].role == "example-agent-ExecutionRole-AbCdEf"
    error_message = "the read policy must go on the agent role"
  }
  assert {
    condition     = aws_iam_role_policy.agent_logs[0].name == "mc-sfdc-run-events-read-logs"
    error_message = "the policy name must follow the function name"
  }
}

run "agent_role_arn_is_refused" {
  command = plan

  variables {
    monte_carlo_agent_role_name = "arn:aws:iam::111122223333:role/example-agent"
  }

  expect_failures = [var.monte_carlo_agent_role_name]
}

run "existing_bucket_paused_x86" {
  command = plan

  variables {
    state_bucket_name = "example-bucket"
    state_prefix      = "orgs/one/"
    schedule_enabled  = false
    architecture      = "x86_64"
    create_log_group  = false
  }

  assert {
    condition     = aws_lambda_function.this.environment[0].variables["STATE_S3_URI"] == "s3://example-bucket/orgs/one/"
    error_message = "STATE_S3_URI must point at the given bucket and prefix"
  }
  assert {
    condition     = length(aws_s3_bucket.state) == 0 && length(aws_cloudwatch_log_group.this) == 0
    error_message = "nothing extra should be created"
  }
  assert {
    condition     = aws_scheduler_schedule.this.state == "DISABLED"
    error_message = "schedule_enabled = false must disable the schedule"
  }
  assert {
    condition     = aws_lambda_function.this.architectures == tolist(["x86_64"])
    error_message = "architecture not applied"
  }
}

run "wrong_checksum_is_refused" {
  command = plan

  variables {
    package_sha256 = "0000000000000000000000000000000000000000000000000000000000000000"
  }

  expect_failures = [aws_lambda_function.this]
}

run "release_download" {
  command = plan

  variables {
    package_path   = null
    package_sha256 = "0000000000000000000000000000000000000000000000000000000000000000"
  }

  override_data {
    target = data.external.package[0]
    values = { result = { path = "tests/empty.zip" } }
  }

  assert {
    condition     = length(data.external.package) == 1
    error_message = "without package_path the module must download"
  }
  assert {
    condition     = data.external.package[0].query.url == "https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases/download/v1.2.3/sfdc-run-events-1.2.3-arm64.zip"
    error_message = "default download URL must be package_version's release asset"
  }
}

# package_version has no default (scripts/check_versions.py fails if one comes back). Leaving it out
# is a "No value for required variable" error before any run, which a test can't expect; null, the
# closest a run can get, must be refused too.
run "package_version_null_is_refused" {
  command = plan

  variables {
    package_version = null
  }

  expect_failures = [var.package_version]
}

run "package_version_with_a_v_is_refused" {
  command = plan

  variables {
    package_version = "v1.2.3"
  }

  expect_failures = [var.package_version]
}

run "bucket_prefix_from_any_function_name" {
  command = plan

  variables {
    function_name = "_Mc_Sfdc_Run_Events_For_A_Very_Long_Org_Name"
  }

  assert {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,36}$", aws_s3_bucket.state[0].bucket_prefix))
    error_message = "bucket_prefix must be a valid S3 bucket name prefix"
  }
}
