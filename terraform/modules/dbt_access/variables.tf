variable "name_prefix" {
  description = "Shared environment resource prefix."
  type        = string
}

variable "vpc_id" {
  description = "Existing CDEBite VPC."
  type        = string
}

variable "subnet_cidr" {
  description = "Nonoverlapping CIDR for the dedicated access subnet."
  type        = string
}

variable "availability_zone_id" {
  description = "Availability Zone ID for the access subnet."
  type        = string
}

variable "redshift_security_group_id" {
  description = "Security group of the existing private warehouse."
  type        = string
}

variable "redshift_port" {
  description = "Private Redshift database port."
  type        = number
  default     = 5439
}

variable "instance_type" {
  description = "Small x86 T3 instance for the SSM relay."
  type        = string
  default     = "t3.micro"
}
