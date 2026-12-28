variable "name_prefix" {
  description = "Naming prefix for IAM resources"
  type        = string
}

variable "data_lake_bucket_arn" {
  description = "ARN of the data lake bucket"
  type        = string
}