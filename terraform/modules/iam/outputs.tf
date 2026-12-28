output "redshift_copy_role_arn" {
  description = "ARN of Redshift COPY IAM role"
  value       = aws_iam_role.redshift_copy.arn
}

output "airbyte_user_name" {
  description = "IAM identity used by Airbyte"
  value       = aws_iam_user.airbyte.name
}