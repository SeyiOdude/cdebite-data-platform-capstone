output "vpc_id" {
  value = module.network.vpc_id
}

output "private_subnet_ids" {
  value = module.network.private_subnet_ids
}

output "data_lake_bucket_name" {
  value = module.storage.bucket_name
}

output "redshift_copy_role_arn" {
  value = module.iam.redshift_copy_role_arn
}

output "redshift_workgroup_name" {
  value = module.redshift.workgroup_name
}

output "redshift_namespace_name" {
  value = module.redshift.namespace_name
}

output "redshift_database_name" {
  value = module.redshift.database_name
}

output "airbyte_user_name" {
  value = module.iam.airbyte_user_name
}