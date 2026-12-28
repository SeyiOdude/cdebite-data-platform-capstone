variable "name_prefix" {
  description = "Naming prefix for Redshift resources"
  type        = string
}

variable "vpc_id" {
  description = "VPC hosting the Redshift warehouse"
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for Redshift"
  type        = list(string)
}

variable "copy_role_arn" {
  description = "IAM role used by Redshift to read S3"
  type        = string
}

variable "base_capacity" {
  description = "Base Redshift processing capacity"
  type        = number
}

variable "max_capacity" {
  description = "Maximum Redshift processing capacity"
  type        = number
}