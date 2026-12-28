"""Run a live, isolated S3-to-Redshift incremental integration test.

No Supabase access, real records, or writes to raw_data/control are required.
Each execution uses fresh QA resources; nothing is automatically deleted.
"""

import argparse
import io
import sys
from pathlib import Path
from string import Template
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import sqlparse

from cdebite.warehouse import incremental as loader
from cdebite.warehouse import run_sql


SQL_DIR = Path("sql/redshift/qa")


def execute_sql(client, filename, scope):
    """Execute a saved QA SQL template with only the generated schema name."""
    if scope.qa_id is None:
        raise ValueError("This test must use an isolated QA scope.")
    sql = Template((SQL_DIR / filename).read_text(encoding="utf-8")).substitute(
        qa_schema=scope.raw_schema
    )
    statement_id = run_sql.submit(client, sqlparse.split(sql))
    print(f"QA SQL statement ID: {statement_id}", flush=True)
    run_sql.wait_for_statement(client, statement_id, loader.TIMEOUT)
    return statement_id


def upload_fixture(s3, scope, filename, rows):
    """Create a small synthetic Parquet object under this run's QA prefix."""
    if scope.qa_id is None:
        raise ValueError("This test must use an isolated QA scope.")
    key = scope.datasets["orders"] + filename
    # Use the same Parquet/SUPER serialization path as the Airbyte orders load.
    schema = pa.schema([
        ("order_id", pa.string()),
        ("amount", pa.int64()),
        ("metadata", pa.struct([("source", pa.string())])),
    ])
    table = pa.Table.from_pylist([
        {"order_id": order_id, "amount": amount, "metadata": {"source": "synthetic_qa"}}
        for order_id, amount in rows
    ], schema=schema)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    s3.put_object(
        Bucket=loader.BUCKET, Key=key, Body=buffer.getvalue(),
        ContentType="application/octet-stream", IfNoneMatch="*",
        ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT,
    )
    print(f"Uploaded QA fixture: {key}", flush=True)


def verify(client, s3, scope, expected_rows, expected_amount, expected_files):
    """Reconcile database data and exact file identities against S3."""
    statement_id = execute_sql(client, "validate_incremental_test.sql", scope)
    result = client.get_statement_result(Id=statement_id)
    actual = tuple(map(run_sql.decode_field, result["Records"][0]))
    expected = (expected_rows, expected_rows, expected_amount, expected_rows)
    # SUM may be returned as a string for a Redshift numeric result.
    if tuple(map(int, actual)) != expected:
        raise RuntimeError(f"QA row validation failed: expected {expected}, got {actual}")

    registry = loader.read_registry(client, scope=scope)
    registered = registry["orders"]
    listed = loader.list_files(s3, scope.datasets["orders"])
    if len(registered) != expected_files or registered != listed:
        raise RuntimeError("QA registry does not exactly match the current fixture files.")

    print(f"PASS: rows={expected_rows}, distinct_ids={expected_rows}, "
          f"amount={expected_amount}, registered_files={expected_files}", flush=True)
    return registry


def run_test(s3, client, scope):
    """Seed a baseline, load one new file, then prove a rerun is a no-op."""
    if scope.qa_id is None:
        raise ValueError("This test must use an isolated QA scope.")
    execute_sql(client, "create_incremental_test.sql", scope)

    # Phase 1: create the baseline through the same production transaction.
    print("\nPHASE 1: baseline (2 synthetic rows)")
    upload_fixture(s3, scope, "baseline.parquet", [("QA-001", 100), ("QA-002", 200)])
    first = loader.list_files(s3, scope.datasets["orders"])
    if len(first) != 1:
        raise RuntimeError("Expected exactly one QA baseline file.")
    loader.apply_batch(s3, client, "orders", list(first.values()), scope=scope)
    registry = verify(client, s3, scope, 2, 300, 1)

    # Phase 2: add a genuinely new file, preview, then execute incremental load.
    print("\nPHASE 2: incremental load (3 additional rows)")
    upload_fixture(s3, scope, "incremental.parquet",
                   [("QA-003", 300), ("QA-004", 400), ("QA-005", 500)])
    plan = loader.run_dataset(s3, client, "orders", registry, False, scope=scope)
    if plan != (1, 1):
        raise RuntimeError(f"Unexpected QA plan: {plan}")
    applied = loader.run_dataset(s3, client, "orders", registry, True, scope=scope)
    if applied != (1, 1):
        raise RuntimeError(f"Unexpected QA apply result: {applied}")
    registry = verify(client, s3, scope, 5, 1500, 2)

    # Phase 3: reload the registry, then repeat the same operation.
    print("\nPHASE 3: idempotent rerun (no additional rows)")
    rerun = loader.run_dataset(s3, client, "orders", registry, True, scope=scope)
    if rerun != (2, 0):
        raise RuntimeError(f"Unexpected QA rerun: {rerun}")
    verify(client, s3, scope, 5, 1500, 2)

    print("\nINTEGRATION TEST: PASS", flush=True)


def main():
    """Require explicit permission to write test resources to the AWS account."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Create isolated QA resources")
    args = parser.parse_args()
    if not args.apply:
        print("Preview only. Add --apply to create a fresh QA schema and two synthetic S3 objects.")
        return 0

    scope = loader.Scope(uuid4().hex[:12])
    print(f"QA schema: {scope.raw_schema}")
    print(f"QA data prefix: s3://{loader.BUCKET}/{scope.datasets['orders']}")
    print(f"QA manifest prefix: s3://{loader.BUCKET}/{scope.manifest_prefix}", flush=True)

    try:
        session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
        account = session.client("sts").get_caller_identity()["Account"]
        if account != run_sql.EXPECTED_ACCOUNT:
            raise RuntimeError("Unexpected AWS account, refusing to create QA resources.")
        run_test(session.client("s3"), session.client("redshift-data"), scope)
        return 0
    except KeyboardInterrupt:
        print("Interrupted. Inspect the latest printed statement ID before proceeding.", file=sys.stderr)
        return 130
    except Exception as error:
        print(f"QA TEST FAILED: {error}", file=sys.stderr)
        return 1
    finally:
        # Retain fixtures for verification and troubleshooting; no automatic deletion.
        print(f"QA run ID: {scope.qa_id}. QA resources retained; production tables not targeted.")


if __name__ == "__main__":
    raise SystemExit(main())
