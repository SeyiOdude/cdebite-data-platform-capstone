"""Preview or remove only the isolated incremental QA resources.

The bucket is versioned: remove the exact QA object versions and delete markers,
rather than leaving excess storage behind with ordinary object deletes.
"""

import argparse
import re
from pathlib import Path
from string import Template
import sys

import boto3
import sqlparse

from cdebite.warehouse import incremental as loader
from cdebite.warehouse import run_sql


SQL_FILE = Path("sql/redshift/qa/cleanup_incremental_test.sql")


def allowed_key(scope, key):
    """Allow only the synthetic fixture names and generated manifest UUIDs."""
    raw = f"raw/_qa_incremental/{scope.qa_id}/orders/"
    manifest = f"{scope.manifest_prefix}orders/"
    if key in {raw + "baseline.parquet", raw + "incremental.parquet"}:
        return True
    if key.startswith(manifest):
        return re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\.json",
                            key[len(manifest):]) is not None
    return False


def list_versions(s3, scope):
    """Collect exact version IDs under this generated QA run's two prefixes."""
    if scope.qa_id is None:
        raise ValueError("Refusing cleanup without an isolated QA run ID.")
    versions, markers = [], []
    # Include the entire run prefix so unexpected files cause refusal.
    for prefix in (f"raw/_qa_incremental/{scope.qa_id}/", scope.manifest_prefix):
        pages = s3.get_paginator("list_object_versions").paginate(
            Bucket=loader.BUCKET, Prefix=prefix, ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT
        )
        for page in pages:
            for field, target in (("Versions", versions), ("DeleteMarkers", markers)):
                for item in page.get(field, []):
                    if not item["Key"].startswith(prefix) or not allowed_key(scope, item["Key"]):
                        raise RuntimeError(f"Unexpected QA object; stopping: {item['Key']}")
                    target.append((item["Key"], item["VersionId"]))
    return versions + markers  # Delete data versions before delete markers.


def cleanup_sql(scope):
    """Build DROP statements for a validated QA schema only."""
    if scope.qa_id is None:
        raise ValueError("Refusing to target a non-QA schema.")
    return sqlparse.split(Template(SQL_FILE.read_text(encoding="utf-8")).substitute(
        qa_schema=scope.raw_schema
    ))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_ids", nargs="+", help="Exact 12-character QA run IDs")
    parser.add_argument("--apply", action="store_true", help="Permanently delete listed QA resources")
    args = parser.parse_args()

    try:
        # Validate all scopes and the account before doing anything destructive.
        scopes = [loader.Scope(run_id) for run_id in dict.fromkeys(args.run_ids)]
        session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
        if session.client("sts").get_caller_identity()["Account"] != run_sql.EXPECTED_ACCOUNT:
            raise RuntimeError("Unexpected AWS target account.")
        s3, client = session.client("s3"), session.client("redshift-data")

        print("APPLY (QA only)" if args.apply else "PREVIEW ONLY — no deletion")
        # Inspect every run before dropping a schema or deleting any versions.
        plans = [(scope, cleanup_sql(scope), list_versions(s3, scope)) for scope in scopes]
        for scope, statements, versions in plans:
            print(f"\nQA schema: {scope.raw_schema}")
            print(f"S3 versions/delete markers: {len(versions)}")
            for key, version_id in versions:
                print(f"  {key}  version={version_id}")
            for statement in statements:
                print(statement)

        if not args.apply:
            print("\nNo resources removed. Review the paths before using --apply.")
            return 0

        for scope, statements, versions in plans:
            # Drop both known tables and the empty schema in one transaction.
            # Stop if RESTRICT reveals an unexpected dependency or object.
            statement_id = run_sql.submit(client, statements)
            print(f"QA cleanup SQL statement ID: {statement_id}", flush=True)
            run_sql.wait_for_statement(client, statement_id, loader.TIMEOUT)
            # Delete specific versions, not the live dataset prefixes.
            for key, version_id in versions:
                s3.delete_object(
                    Bucket=loader.BUCKET, Key=key, VersionId=version_id,
                    ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT,
                )
            if list_versions(s3, scope):
                raise RuntimeError(f"QA objects remain for {scope.qa_id}; inspect before retrying.")
            print(f"QA CLEANUP: PASS — {scope.qa_id}", flush=True)
        return 0

    except KeyboardInterrupt:
        print("Interrupted; check any printed statement ID before retrying.", file=sys.stderr)
        return 130
    except Exception as error:
        print(f"QA CLEANUP FAILED: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
