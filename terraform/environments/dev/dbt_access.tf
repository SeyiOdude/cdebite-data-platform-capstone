# Development-only connection bridge. Turn off this flag to remove the
# bridge and its access resources; the existing warehouse is not replaced.
variable "enable_dbt_access" {
  description = "Provision the EC2/SSM bridge for local dbt development."
  type        = bool
  default     = true
}

module "dbt_access" {
  count  = var.enable_dbt_access ? 1 : 0
  source = "../../modules/dbt_access"

  name_prefix                = "cdebite-dev"
  vpc_id                     = module.network.vpc_id
  subnet_cidr                = "10.20.40.0/24"
  availability_zone_id       = "eun1-az1"
  redshift_security_group_id = module.redshift.security_group_id
}

output "dbt_access_instance_id" {
  description = "EC2 instance ID for local SSM port forwarding."
  value       = try(module.dbt_access[0].instance_id, null)
}
