#!/usr/bin/env bash
# Start the encrypted SSM tunnel from WSL. Leave this terminal running.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AWS_PROFILE="${AWS_PROFILE:-cdebite-target}"
export AWS_REGION=eu-north-1

if ! command -v session-manager-plugin >/dev/null 2>&1; then
    echo "Install the AWS Session Manager plugin in WSL first." >&2
    exit 1
fi

account="$(aws sts get-caller-identity --query Account --output text)"
if [[ "$account" != "000000000000" ]]; then
    echo "Unexpected AWS account: refusing to start the tunnel." >&2
    exit 1
fi

instance_id="$(terraform -chdir="$ROOT/terraform/environments/dev" output -raw dbt_access_instance_id)"
endpoint="$(aws redshift-serverless get-workgroup \
    --workgroup-name cdebite-dev-workgroup \
    --query 'workgroup.endpoint.address' --output text)"

if [[ ! "$instance_id" =~ ^i-[0-9a-f]+$ || ! "$endpoint" =~ ^[a-z0-9.-]+\.redshift-serverless\.amazonaws\.com$ ]]; then
    echo "Missing or unexpected bridge/warehouse endpoint." >&2
    exit 1
fi

# The bridge needs to be running and registered with Systems Manager.
echo "Redshift endpoint: $endpoint"
echo "Forwarding localhost:15439 to the private warehouse port 5439."
echo "Keep this session open while running dbt in another terminal."
exec aws ssm start-session \
    --target "$instance_id" \
    --document-name AWS-StartPortForwardingSessionToRemoteHost \
    --parameters "{\"host\":[\"$endpoint\"],\"portNumber\":[\"5439\"],\"localPortNumber\":[\"15439\"]}"
