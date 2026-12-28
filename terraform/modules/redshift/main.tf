resource "aws_security_group" "redshift" {
  name        = "${var.name_prefix}-redshift-sg"
  description = "Controls access to the private Redshift warehouse"
  vpc_id      = var.vpc_id

  tags = {
    Name = "${var.name_prefix}-redshift-sg"
  }
}

resource "aws_redshiftserverless_namespace" "this" {
  namespace_name = "${var.name_prefix}-namespace"

  db_name        = "cdebite"
  admin_username = "cdebite_admin"

  manage_admin_password = true

  iam_roles = [
    var.copy_role_arn
  ]

  default_iam_role_arn = var.copy_role_arn
}

resource "aws_redshiftserverless_workgroup" "this" {
  workgroup_name = "${var.name_prefix}-workgroup"
  namespace_name = aws_redshiftserverless_namespace.this.namespace_name

  base_capacity = var.base_capacity
  max_capacity  = var.max_capacity

  publicly_accessible  = false
  enhanced_vpc_routing = false

  subnet_ids = var.subnet_ids

  security_group_ids = [
    aws_security_group.redshift.id
  ]

  port = 5439

  config_parameter {
    parameter_key   = "require_ssl"
    parameter_value = "true"
  }
}

resource "aws_redshiftserverless_usage_limit" "daily" {
  resource_arn  = aws_redshiftserverless_workgroup.this.arn
  usage_type    = "serverless-compute"
  amount        = 4
  period        = "daily"
  breach_action = "deactivate"
}

resource "aws_redshiftserverless_usage_limit" "monthly" {
  resource_arn  = aws_redshiftserverless_workgroup.this.arn
  usage_type    = "serverless-compute"
  amount        = 20
  period        = "monthly"
  breach_action = "emit-metric"
}