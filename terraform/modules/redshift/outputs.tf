output "namespace_name" {
  value = aws_redshiftserverless_namespace.this.namespace_name
}

output "workgroup_name" {
  value = aws_redshiftserverless_workgroup.this.workgroup_name
}

output "security_group_id" {
  value = aws_security_group.redshift.id
}

output "database_name" {
  value = aws_redshiftserverless_namespace.this.db_name
}