# CDEBite dbt transformations

Local development connects to the **private** Redshift Serverless workgroup
through the existing SSM port-forwarding script. Run the commands from the
repository root, in WSL.

## One-time setup

```bash
uv add 'dbt-core==1.12.8' 'dbt-redshift==1.11.2'
cp -n dbt/profiles.yml.example dbt/profiles.yml
```

The project `.gitignore` already excludes the actual profile, logs and dbt
build output. The example contains environment references, not credentials.

## Connect

Keep `bash scripts/redshift_tunnel.sh` running in a separate terminal.
Map the real warehouse hostname to loopback in WSL so that the driver connects
through the tunnel while validating the certificate against the actual hostname.

```bash
grep -qF '127.0.0.1 cdebite-dev-workgroup.000000000000.eu-north-1.redshift-serverless.amazonaws.com # cdebite-dbt-tunnel' /etc/hosts || \
  printf '%s\n' '127.0.0.1 cdebite-dev-workgroup.000000000000.eu-north-1.redshift-serverless.amazonaws.com # cdebite-dbt-tunnel' | sudo tee -a /etc/hosts >/dev/null

uv run python -m cdebite.warehouse.run_dbt debug
```

The runner checks the AWS account, workgroup privacy and local DNS mapping;
then obtains fresh, one-hour database credentials from AWS using the existing
named AWS profile. It passes them to dbt in the child process environment;
it does not write the password to disk. The profile uses full TLS certificate
and hostname verification. The default dbt development schema is `dbt_dev`.

The IAM role must have permission to get credentials and the database user must
have the appropriate SQL privileges. The dev schema is a target convention,
not an access-control boundary. Use a dedicated least-privilege dbt role for
production automation.

## End of session

Stop the tunnel with Ctrl+C in its terminal. Remove the tunnel-only hosts entry
when direct endpoint resolution is required:

```bash
sudo sed -i '/# cdebite-dbt-tunnel$/d' /etc/hosts
```

WSL can regenerate /etc/hosts on restart; reapply the entry as needed.
