# dbt development access

The CDEBite Redshift Serverless warehouse stays private. This module creates
a small, dedicated EC2 bridge for AWS Systems Manager remote-host port
forwarding. The bridge is not a dbt compute server.

## Connectivity

- Existing VPC: 10.20.0.0/16.
- One new access subnet: 10.20.40.0/24, eu-north-1 AZ ID eun1-az1.
- Only the new subnet gets an internet gateway route.
- The bridge has an automatically assigned public IPv4 address for outbound
  SSM access, **no inbound security group rules**, no SSH key, IMDSv2
  mandatory, and an encrypted EBS root volume.
- Outbound TCP 443 to IPv4 destinations enables SSM service communication.
  Outbound TCP 5439 is restricted to the Redshift security group.
- The existing Redshift security group receives one TCP 5439 ingress rule
  referencing the bridge security group. No public or CIDR-wide database
  ingress is added. The Redshift workgroup remains private.
- The EC2 instance role has AmazonSSMManagedInstanceCore. It does not obtain
  S3 or database permissions. The user's own AWS credentials still authorise
  the tunnel and Redshift authentication.

## Deployment

Run from the repository root, with the existing target account login:

```bash
export AWS_PROFILE=cdebite-target
terraform -chdir=terraform/environments/dev init
terraform -chdir=terraform/environments/dev validate
terraform -chdir=terraform/environments/dev plan -out=dbt-access.tfplan
```

Review the plan before applying. An unchanged existing deployment should
show 13 new resources and no modifications or deletions of existing state
resources (the new Redshift ingress is a separate rule resource). The
configuration assumes the VPC has no existing attached internet gateway
and the new subnet CIDR is unused. Check actual AWS state if those assumptions
are uncertain. Never apply an unexpected change to the workgroup, private
subnets, storage, or any other existing service.

After approval:

```bash
terraform -chdir=terraform/environments/dev apply dbt-access.tfplan
```

Wait for the new instance to appear as Online in Systems Manager:

```bash
aws ssm describe-instance-information --profile cdebite-target --region eu-north-1 --output table
```

The local Session Manager plugin is required in WSL. Install it from the
official AWS instructions before running:

```bash
bash scripts/redshift_tunnel.sh
```

The script forwards local TCP port 15439 to Redshift port 5439; leave the
terminal open when using dbt. A tunnel provides network connectivity only;
database authentication and TLS verification must still be configured.

## Cost and operation

The t3.micro instance, public IPv4 address while allocated, and EBS volume
can incur AWS charges. This design does not need a NAT gateway or
Systems Manager interface VPC endpoints. When finished with a development
session, close the tunnel (Ctrl+C) and stop only the bridge:

```bash
aws ec2 stop-instances --instance-ids "$(terraform -chdir=terraform/environments/dev output -raw dbt_access_instance_id)" --profile cdebite-target --region eu-north-1
```

The root EBS volume remains billable when stopped. Start again using:

```bash
aws ec2 start-instances --instance-ids "$(terraform -chdir=terraform/environments/dev output -raw dbt_access_instance_id)" --profile cdebite-target --region eu-north-1
```

For permanent removal, deliberately change `enable_dbt_access` to false in
the dev configuration and review the resulting Terraform plan before
applying. Do not destroy the full dev environment. The default is true
because the module is part of the development environment; using a one-off
false variable without persisting that choice would recreate it on a later
default apply.

The new gateway/subnet/role and security groups are dedicated to this
module. Do not place other workloads in them without reviewing lifecycle
and security requirements. The standard AL2023 AMI and t3.micro require
availability in the selected zone. Local HCL parsing and shell syntax
checks do not replace your live Terraform validation and plan.
