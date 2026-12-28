# Dedicated public subnet for outbound SSM traffic only.
# Existing private subnet route tables and the Redshift workgroup are unchanged.
resource "aws_internet_gateway" "this" {
  vpc_id = var.vpc_id

  tags = {
    Name = "${var.name_prefix}-dbt-access-igw"
  }
}

resource "aws_subnet" "this" {
  vpc_id                  = var.vpc_id
  cidr_block              = var.subnet_cidr
  availability_zone_id    = var.availability_zone_id
  map_public_ip_on_launch = false

  tags = {
    Name = "${var.name_prefix}-dbt-access-public"
    Tier = "public"
  }
}

resource "aws_route_table" "this" {
  vpc_id = var.vpc_id

  tags = {
    Name = "${var.name_prefix}-dbt-access-public-rt"
  }
}

resource "aws_route" "internet" {
  route_table_id         = aws_route_table.this.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.this.id
}

resource "aws_route_table_association" "this" {
  subnet_id      = aws_subnet.this.id
  route_table_id = aws_route_table.this.id
}

# The bridge initiates outbound HTTPS to Systems Manager.
# No inbound SSH, RDP or database connection is allowed to the EC2 instance.
resource "aws_security_group" "this" {
  name        = "${var.name_prefix}-dbt-access-sg"
  description = "Outbound SSM and private Redshift access only"
  vpc_id      = var.vpc_id

  tags = {
    Name = "${var.name_prefix}-dbt-access-sg"
  }
}

resource "aws_vpc_security_group_egress_rule" "https" {
  security_group_id = aws_security_group.this.id
  description       = "HTTPS for outbound SSM Agent connections"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "redshift" {
  security_group_id            = aws_security_group.this.id
  description                  = "Private Redshift connection"
  ip_protocol                  = "tcp"
  from_port                    = var.redshift_port
  to_port                      = var.redshift_port
  referenced_security_group_id = var.redshift_security_group_id
}

# Authorise only instances carrying the dedicated bridge security group.
resource "aws_vpc_security_group_ingress_rule" "redshift" {
  security_group_id            = var.redshift_security_group_id
  description                  = "dbt development via SSM bridge"
  ip_protocol                  = "tcp"
  from_port                    = var.redshift_port
  to_port                      = var.redshift_port
  referenced_security_group_id = aws_security_group.this.id
}

# The EC2 instance needs SSM registration, not S3 or Redshift permissions.
resource "aws_iam_role" "this" {
  name = "${var.name_prefix}-dbt-access-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.this.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "this" {
  name = "${var.name_prefix}-dbt-access-profile"
  role = aws_iam_role.this.name
}

# Amazon Linux 2023 includes SSM Agent on standard AWS AMIs.
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "this" {
  ami                         = nonsensitive(data.aws_ssm_parameter.al2023.value)
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.this.id
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.this.id]
  iam_instance_profile        = aws_iam_instance_profile.this.name

  # No SSH key pair is created or required.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  # Avoid unlimited T3 CPU burst charges for a small network relay.
  credit_specification {
    cpu_credits = "standard"
  }

  root_block_device {
    encrypted             = true
    volume_type           = "gp3"
    volume_size           = 8
    delete_on_termination = true
  }

  user_data = <<-EOF
    #!/bin/bash
    systemctl enable --now amazon-ssm-agent
  EOF

  tags = {
    Name    = "${var.name_prefix}-dbt-access"
    Purpose = "SSM port forwarding for dbt development"
  }

  # Ensure outbound network access and the SSM policy are ready at launch.
  depends_on = [
    aws_route.internet,
    aws_route_table_association.this,
    aws_iam_role_policy_attachment.ssm,
    aws_vpc_security_group_egress_rule.https,
  ]
}
