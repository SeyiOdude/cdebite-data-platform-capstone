output "instance_id" {
  description = "Managed EC2 instance used as the SSM session target."
  value       = aws_instance.this.id
}

output "subnet_id" {
  description = "Dedicated public access subnet."
  value       = aws_subnet.this.id
}

output "security_group_id" {
  description = "Security group with no inbound access."
  value       = aws_security_group.this.id
}
