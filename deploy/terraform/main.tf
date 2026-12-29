data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  log_group_name = "/montecarlo/sfdc-run-events"
  log_group_arn  = "arn:${data.aws_partition.current.partition}:logs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:log-group:${local.log_group_name}"
  state_bucket   = var.state_bucket_name != null ? var.state_bucket_name : aws_s3_bucket.state[0].id
  state_s3_uri   = "s3://${local.state_bucket}/${var.state_prefix}"
  notify         = var.alarm_sns_topic_arn != null ? [var.alarm_sns_topic_arn] : []
  use_vpc        = length(var.subnet_ids) > 0 && length(var.security_group_ids) > 0
  function_arn   = "arn:${data.aws_partition.current.partition}:lambda:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:function:${var.function_name}"

  # Stays true after the function leaves the VPC for as long as keep_vpc_permissions is set.
  grant_vpc_permissions = local.use_vpc || var.keep_vpc_permissions
}

# A reminder at every plan and apply, not an error: the option is only needed until Lambda has deleted
# the function's network interfaces.
check "keep_vpc_permissions_is_temporary" {
  assert {
    condition     = local.use_vpc || !var.keep_vpc_permissions
    error_message = "The function is outside a VPC and keep_vpc_permissions still keeps its role's EC2 permissions. Once Lambda has deleted the function's network interfaces, remove keep_vpc_permissions and apply again; see \"Leave the VPC\" in docs/deployment.md."
  }
}

# State bucket (only when state_bucket_name is not given)

resource "aws_s3_bucket" "state" {
  count         = var.state_bucket_name == null ? 1 : 0
  bucket_prefix = "mc-${substr(trim(replace(lower(var.function_name), "_", "-"), "-"), 0, 26)}-state-"
  tags          = var.tags

  # force_destroy stays false: terraform destroy refuses to delete the bucket while it holds the
  # collector's state, so the position in the event streams is not lost by accident.
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  count  = length(aws_s3_bucket.state)
  bucket = aws_s3_bucket.state[0].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  count                   = length(aws_s3_bucket.state)
  bucket                  = aws_s3_bucket.state[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "state" {
  count  = length(aws_s3_bucket.state)
  bucket = aws_s3_bucket.state[0].id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "state" {
  count  = length(aws_s3_bucket.state)
  bucket = aws_s3_bucket.state[0].id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  count  = length(aws_s3_bucket.state)
  bucket = aws_s3_bucket.state[0].id

  rule {
    id     = "expire-old-versions"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 7
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  depends_on = [aws_s3_bucket_versioning.state]
}

resource "aws_s3_bucket_policy" "state" {
  count  = length(aws_s3_bucket.state)
  bucket = aws_s3_bucket.state[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.state[0].arn, "${aws_s3_bucket.state[0].arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })

  depends_on = [aws_s3_bucket_public_access_block.state]
}

# Logs

resource "aws_cloudwatch_log_group" "this" {
  count             = var.create_log_group ? 1 : 0
  name              = local.log_group_name
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

# Function role: read the two secrets, read and write the state prefix, write the log group.

data "aws_iam_policy_document" "assume_lambda" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "function" {
  statement {
    sid       = "ReadSecrets"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.salesforce_secret_arn, var.monte_carlo_secret_arn]
  }

  dynamic "statement" {
    for_each = var.secrets_kms_key_arn != null ? [var.secrets_kms_key_arn] : []
    content {
      sid       = "DecryptSecrets"
      actions   = ["kms:Decrypt"]
      resources = [statement.value]
      condition {
        test     = "StringEquals"
        variable = "kms:ViaService"
        values   = ["secretsmanager.${data.aws_region.current.region}.amazonaws.com"]
      }
    }
  }

  statement {
    sid       = "ReadWriteState"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.state_bucket}/${var.state_prefix}*"]
  }

  statement {
    sid       = "ListState"
    actions   = ["s3:ListBucket"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.state_bucket}"]
    # No s3:prefix condition: S3 only answers NoSuchKey (instead of AccessDenied) for a missing
    # object when ListBucket is granted unconditionally, and the collector needs NoSuchKey to
    # recognise its first run.
  }

  statement {
    sid       = "WriteLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${local.log_group_arn}:*"]
  }

  # Only in a VPC, or with keep_vpc_permissions: Lambda uses the function's role to create and
  # delete its network interfaces in the subnets. The same EC2 actions as the AWS managed policy
  # AWSLambdaVPCAccessExecutionRole; EC2 doesn't let them be limited to given subnets for Lambda.
  # Lambda deletes the interfaces some time after the function leaves the VPC or is destroyed.
  # keep_vpc_permissions keeps these statements after the function leaves; without it, and on
  # destroy, they go before Lambda is done and the interfaces are left behind. See "Leave the VPC"
  # in docs/deployment.md.
  dynamic "statement" {
    for_each = local.grant_vpc_permissions ? [1] : []
    content {
      sid = "VpcNetworkInterfaces"
      actions = [
        "ec2:CreateNetworkInterface",
        "ec2:DescribeNetworkInterfaces",
        "ec2:DescribeSubnets",
        "ec2:DeleteNetworkInterface",
        "ec2:AssignPrivateIpAddresses",
        "ec2:UnassignPrivateIpAddresses",
      ]
      resources = ["*"]
    }
  }

  # The function's own code can't use the actions above, nor ec2:DetachNetworkInterface (as in AWS's
  # example): the deny matches calls made with the role from inside the function, not Lambda's calls
  # for its interfaces. The ARN is built from the name, as the function itself depends on this
  # policy.
  dynamic "statement" {
    for_each = local.grant_vpc_permissions ? [1] : []
    content {
      sid    = "VpcNetworkInterfacesNotFromCode"
      effect = "Deny"
      actions = [
        "ec2:CreateNetworkInterface",
        "ec2:DescribeNetworkInterfaces",
        "ec2:DescribeSubnets",
        "ec2:DeleteNetworkInterface",
        "ec2:AssignPrivateIpAddresses",
        "ec2:UnassignPrivateIpAddresses",
        "ec2:DetachNetworkInterface",
      ]
      resources = ["*"]
      condition {
        test     = "ArnEquals"
        variable = "lambda:SourceFunctionArn"
        values   = [local.function_arn]
      }
    }
  }
}

resource "aws_iam_role" "function" {
  name_prefix        = substr("${var.function_name}-", 0, 38)
  description        = "Monte Carlo Salesforce Data Cloud run-events collector"
  assume_role_policy = data.aws_iam_policy_document.assume_lambda.json
  tags               = var.tags
}

resource "aws_iam_role_policy" "function" {
  name   = "sfdc-run-events"
  role   = aws_iam_role.function.id
  policy = data.aws_iam_policy_document.function.json
}

# Read-only access to the collector's logs for the Monte Carlo agent's role, so support can read
# them through the agent. The agent looks for the group in its own account and region.
data "aws_iam_policy_document" "agent_logs" {
  count = var.monte_carlo_agent_role_name != null ? 1 : 0

  statement {
    sid       = "ReadCollectorLogs"
    actions   = ["logs:FilterLogEvents", "logs:StartQuery", "logs:GetQueryResults", "logs:Describe*"]
    resources = ["${local.log_group_arn}:*"]
  }

  # StopQuery names a query id, not a log group, so it can't be limited to this group. The agent's
  # own stack grants the same.
  statement {
    sid       = "StopQueries"
    actions   = ["logs:StopQuery"]
    resources = ["arn:${data.aws_partition.current.partition}:logs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:log-group:*"]
  }
}

resource "aws_iam_role_policy" "agent_logs" {
  count  = var.monte_carlo_agent_role_name != null ? 1 : 0
  name   = "${var.function_name}-read-logs"
  role   = var.monte_carlo_agent_role_name
  policy = data.aws_iam_policy_document.agent_logs[0].json
}

# Function

resource "aws_lambda_function" "this" {
  function_name                  = var.function_name
  description                    = "Monte Carlo Salesforce Data Cloud run-events collector"
  runtime                        = "python3.12"
  handler                        = "app.handler.handler"
  architectures                  = [var.architecture]
  memory_size                    = 512
  timeout                        = 50
  reserved_concurrent_executions = 1
  role                           = aws_iam_role.function.arn
  filename                       = local.package_file
  source_code_hash               = filebase64sha256(local.package_file)

  logging_config {
    log_group  = local.log_group_name
    log_format = "Text"
  }

  dynamic "vpc_config" {
    for_each = local.use_vpc ? [1] : []
    content {
      subnet_ids         = var.subnet_ids
      security_group_ids = var.security_group_ids
    }
  }

  environment {
    variables = {
      SFDC_SECRET_ARN                   = var.salesforce_secret_arn
      SFDC_JWT_AUDIENCE                 = var.salesforce_login_url
      MC_SECRET_ARN                     = var.monte_carlo_secret_arn
      MC_ETL_CONTAINER_UUID             = var.monte_carlo_etl_container_uuid
      MC_INGEST_ENDPOINT                = var.monte_carlo_ingest_endpoint
      STATE_S3_URI                      = local.state_s3_uri
      JOB_REFRESH_SECONDS               = tostring(var.job_refresh_seconds)
      TOKEN_CHECK_AFTER_SILENCE_SECONDS = tostring(var.token_check_after_silence_seconds)
      TOKEN_CHECK_INTERVAL_SECONDS      = tostring(var.token_check_interval_seconds)
      EVENT_TYPES                       = "data_stream,data_graph,search_index"
    }
  }

  tags = var.tags

  lifecycle {
    precondition {
      condition     = var.package_path == null || var.package_sha256 == null || try(filesha256(var.package_path), "") == var.package_sha256
      error_message = "The SHA-256 of package_path does not match package_sha256."
    }
    precondition {
      condition     = (length(var.subnet_ids) > 0) == (length(var.security_group_ids) > 0)
      error_message = "subnet_ids and security_group_ids must both be set (to run in a VPC) or both be empty."
    }
  }

  depends_on = [aws_cloudwatch_log_group.this, aws_iam_role_policy.function]
}

# The schedule invokes the function asynchronously. No retries after an error, and an invocation
# that can't start (the previous one still running) waits at most 60 s before it is dropped, so
# invocations never pile up. The next minute's run picks up the same events.
resource "aws_lambda_function_event_invoke_config" "this" {
  function_name                = aws_lambda_function.this.function_name
  qualifier                    = "$LATEST"
  maximum_retry_attempts       = 0
  maximum_event_age_in_seconds = 60
}

# Schedule

data "aws_iam_policy_document" "assume_scheduler" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "schedule" {
  name_prefix        = substr("${var.function_name}-schedule-", 0, 38)
  description        = "Lets EventBridge Scheduler start the Monte Carlo run-events collector"
  assume_role_policy = data.aws_iam_policy_document.assume_scheduler.json
  tags               = var.tags
}

resource "aws_iam_role_policy" "schedule" {
  name = "invoke-function"
  role = aws_iam_role.schedule.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "lambda:InvokeFunction"
      Resource = aws_lambda_function.this.arn
    }]
  })
}

resource "aws_scheduler_schedule" "this" {
  name                = var.function_name
  description         = "Starts the Monte Carlo run-events collector every minute"
  schedule_expression = "rate(1 minute)"
  state               = var.schedule_enabled ? "ENABLED" : "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.this.arn
    role_arn = aws_iam_role.schedule.arn
    input    = "{}"

    retry_policy {
      maximum_retry_attempts       = 0
      maximum_event_age_in_seconds = 60
    }
  }
}

# Alarms

resource "aws_cloudwatch_metric_alarm" "errors" {
  alarm_name          = "${var.function_name}-errors"
  alarm_description   = "The Monte Carlo run-events collector failed in each of the last 3 five-minute periods. Check its logs in ${local.log_group_name}."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.this.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 3
  datapoints_to_alarm = 3
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.notify
  ok_actions          = local.notify
  tags                = var.tags
}

resource "aws_cloudwatch_metric_alarm" "throttles" {
  alarm_name          = "${var.function_name}-throttles"
  alarm_description   = "Invocations of the Monte Carlo run-events collector were throttled in each of the last 3 five-minute periods, so runs may be delayed."
  namespace           = "AWS/Lambda"
  metric_name         = "Throttles"
  dimensions          = { FunctionName = aws_lambda_function.this.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 3
  datapoints_to_alarm = 3
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.notify
  ok_actions          = local.notify
  tags                = var.tags
}

# Pushing is retried every run while Monte Carlo refuses or fails it, so the function itself
# succeeds and the errors alarm stays quiet. The invocation summary line reports how long the
# oldest run has been waiting; this alarm fires when that stays above the threshold.
resource "aws_cloudwatch_log_metric_filter" "push_stalled" {
  name           = "${var.function_name}-oldest-unpushed-age"
  log_group_name = local.log_group_name
  # Matches only this function's lines, so collectors sharing the log group don't mix.
  pattern = "{ ($.msg = \"invocation summary\") && ($.extra.lambda_function = \"${var.function_name}\") && ($.extra.summary.push_failures >= 1) && ($.extra.summary.oldest_unpushed_age_s > 0) }"

  metric_transformation {
    namespace = "MonteCarlo/SfdcRunEvents"
    name      = "${var.function_name}-OldestUnpushedAgeSeconds"
    value     = "$.extra.summary.oldest_unpushed_age_s"
    unit      = "Seconds"
  }

  depends_on = [aws_cloudwatch_log_group.this]
}

resource "aws_cloudwatch_metric_alarm" "push_stalled" {
  alarm_name          = "${var.function_name}-push-stalled"
  alarm_description   = "Runs have been waiting to reach Monte Carlo for longer than the threshold because pushes keep failing. Nothing is lost while this lasts, but nothing new reaches Monte Carlo. Look for push errors in ${local.log_group_name}."
  namespace           = "MonteCarlo/SfdcRunEvents"
  metric_name         = aws_cloudwatch_log_metric_filter.push_stalled.metric_transformation[0].name
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  datapoints_to_alarm = 2
  threshold           = var.push_stalled_alarm_seconds
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.notify
  ok_actions          = local.notify
  tags                = var.tags
}
