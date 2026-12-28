"""Run dbt through the local SSM tunnel using temporary Redshift credentials."""

import ipaddress
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.warehouse.run_sql import (
    AWS_PROFILE,
    AWS_REGION,
    DATABASE,
    EXPECTED_ACCOUNT,
    WORKGROUP,
)

DBT_DIR = Path(__file__).resolve().parents[3] / "dbt"
LOCAL_PORT = 15439


def require_loopback(host):
    """Preserve the Redshift TLS hostname while routing through SSM."""
    addresses = {
        ipaddress.ip_address(result[4][0])
        for result in socket.getaddrinfo(host, LOCAL_PORT, type=socket.SOCK_STREAM)
    }
    if not addresses or not all(address.is_loopback for address in addresses):
        raise RuntimeError(
            f"{host} must resolve only to loopback. "
            "Check the local /etc/hosts tunnel entry."
        )


def dbt_environment():
    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    if session.client("sts").get_caller_identity()["Account"] != EXPECTED_ACCOUNT:
        raise RuntimeError("AWS profile points to an unexpected account.")

    redshift = session.client("redshift-serverless")
    workgroup = redshift.get_workgroup(workgroupName=WORKGROUP)["workgroup"]
    if workgroup["publiclyAccessible"]:
        raise RuntimeError("Expected a private Redshift workgroup.")

    host = workgroup["endpoint"]["address"]
    require_loopback(host)

    credentials = redshift.get_credentials(
        workgroupName=WORKGROUP,
        dbName=DATABASE,
        durationSeconds=3600,
    )
    return {
        **os.environ,
        "DBT_REDSHIFT_HOST": host,
        "DBT_REDSHIFT_PORT": str(LOCAL_PORT),
        "DBT_REDSHIFT_USER": credentials["dbUser"],
        "DBT_ENV_SECRET_REDSHIFT_PASSWORD": credentials["dbPassword"],
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        args = ["debug"]

    dbt = shutil.which("dbt")
    if not dbt:
        print("Install dbt-redshift in the project environment first.", file=sys.stderr)
        return 1
    if not (DBT_DIR / "profiles.yml").is_file():
        print("Copy dbt/profiles.yml.example to dbt/profiles.yml first.", file=sys.stderr)
        return 1

    try:
        env = dbt_environment()
        command = [
            dbt,
            *args,
            "--project-dir", str(DBT_DIR),
            "--profiles-dir", str(DBT_DIR),
        ]
        return subprocess.run(command, env=env, cwd=DBT_DIR, check=False).returncode
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "Unknown")
        print(f"AWS request failed ({code}). Check the AWS login and IAM permissions.",
              file=sys.stderr)
    except (BotoCoreError, OSError, RuntimeError) as error:
        print(f"dbt setup failed: {error}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
