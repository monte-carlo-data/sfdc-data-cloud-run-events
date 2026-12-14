output "function_name" {
  value = aws_lambda_function.this.function_name
}

output "function_arn" {
  value = aws_lambda_function.this.arn
}

output "schedule_name" {
  value = aws_scheduler_schedule.this.name
}

output "state_s3_uri" {
  value = local.state_s3_uri
}

output "log_group_name" {
  description = "The collector's log group. To let your Monte Carlo agent serve these logs, add this name to the agent's MCD_ALLOWED_LOG_GROUPS environment variable."
  value       = local.log_group_name
}
