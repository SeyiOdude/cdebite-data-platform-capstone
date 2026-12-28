variable "name_prefix" {
  description = "Naming prefix for network resources"
  type        = string
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
}

variable "private_subnets" {
  description = "Private subnet CIDRs and availability zones"

  type = map(object({
    cidr  = string
    az_id = string
  }))
}