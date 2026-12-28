"""Load only new immutable Parquet files into Redshift.

Planning is the default. It reads S3 and Redshift metadata, but never creates
manifests or loads data. Use --apply with one named dataset after reviewing it.
"""

import argparse
import json
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from string import Template
from uuid import uuid4

import boto3
import sqlparse
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.warehouse import run_sql


# Append-only streams only. Full-refresh snapshots have different semantics.
BUCKET = "cdebite-data-lake-000000000000-eu-north-1"
DATASETS = {
    "order_items": "raw/supabase/cde_capstone_project/order_items/",
    "orders": "raw/supabase/cde_capstone_project/orders/",
    "payments": "raw/supabase/cde_capstone_project/payments/",
    "restaurants": "raw/supabase/cde_capstone_project/restaurants/",
    "users": "raw/supabase/cde_capstone_project/users/",
    "app_events": "raw/telemetry/app_events/",
    "driver_gps_pings": "raw/telemetry/driver_gps_pings/",
}
SQL_DIR = Path("sql/redshift/control")
BATCH_SIZE = 50
TIMEOUT = 600


@dataclass(frozen=True)
class Scope:
    """Default to production; allow only an explicitly isolated QA namespace."""

    qa_id: str | None = None

    def __post_init__(self):
        if self.qa_id is not None and not re.fullmatch(r"[a-f0-9]{12}", self.qa_id):
            raise ValueError("QA scope requires exactly 12 lowercase hexadecimal characters.")

    @property
    def raw_schema(self):
        return f"qa_incremental_{self.qa_id}" if self.qa_id else "raw_data"

    @property
    def registry_table(self):
        return f"{self.raw_schema}.loaded_files" if self.qa_id else "control.loaded_files"

    @property
    def datasets(self):
        return {"orders": f"raw/_qa_incremental/{self.qa_id}/orders/"} if self.qa_id else DATASETS

    @property
    def manifest_prefix(self):
        return f"manifests/qa_incremental/{self.qa_id}/" if self.qa_id else "manifests/redshift/"


PRODUCTION = Scope()


@dataclass(frozen=True)
class File:
    """Object identity: compare all fields, not file name or size alone."""

    key: str
    etag: str
    size: int
    last_modified: datetime


def utc(value):
    """Normalize S3 and Redshift timestamps to UTC for correct comparisons."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def s3_file(key, obj, *, head=False):
    """Convert S3 list/head metadata into a validated object identity."""
    # The project generates simple ASCII paths. Reject unfamiliar path syntax
    # rather than guessing how Redshift's manifest reader will interpret it.
    if not re.fullmatch(r"[A-Za-z0-9_./=\-]+", key) or len(key.encode()) > 1024:
        raise ValueError(f"Unsupported object key: {key!r}")
    etag = obj.get("ETag", "").strip('"')
    size = int(obj["ContentLength" if head else "Size"])
    if not etag or len(etag.encode()) > 256 or size <= 0:
        raise ValueError(f"Incomplete object metadata: {key}")
    return File(key, etag, size, utc(obj["LastModified"]))


def list_files(s3, prefix):
    """Discover all current Parquet files, following every S3 result page."""
    result = {}
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix, ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                if key in result:
                    raise ValueError(f"Repeated key in S3 listing: {key}")
                result[key] = s3_file(key, obj)
    return result


def read_registry(client, *, scope=PRODUCTION):
    """Read the committed incremental file registry using a saved SQL query."""
    sql = Template((SQL_DIR / "read_incremental_registry.sql").read_text(encoding="utf-8")).substitute(
        registry_table=scope.registry_table
    )
    response = client.execute_statement(
        WorkgroupName=run_sql.WORKGROUP,
        Database=run_sql.DATABASE,
        Sql=sql,
        Parameters=[{"name": "bucket", "value": BUCKET}],
    )
    statement_id = response["Id"]
    print(f"Registry query ID: {statement_id}")
    run_sql.wait_for_statement(client, statement_id, TIMEOUT)

    registry = {dataset: {} for dataset in scope.datasets}
    for page in client.get_paginator("get_statement_result").paginate(Id=statement_id):
        for row in page.get("Records", []):
            dataset, key, etag, size, modified = map(run_sql.decode_field, row)
            if dataset not in registry or not key.startswith(scope.datasets[dataset]):
                raise ValueError(f"Unexpected registry entry: {dataset}/{key}")
            if key in registry[dataset]:
                raise ValueError(f"Repeated registry key: {dataset}/{key}")
            registry[dataset][key] = File(key, etag, int(size), utc(modified))
    return registry


def plan_files(current, registered):
    """Classify exact matches, new files and unsafe mutations/deletions."""
    # Every append dataset already has a baseline. Refuse to treat an empty
    # registry as permission to replay the existing raw table.
    if not registered:
        raise RuntimeError("Existing baseline registry is empty; refusing to plan a reload.")

    missing = sorted(set(registered) - set(current))
    changed = sorted(key for key in registered.keys() & current.keys()
                     if registered[key] != current[key])
    new = [current[key] for key in sorted(set(current) - set(registered))]
    skipped = len(registered) - len(missing) - len(changed)
    return new, skipped, missing, changed


def sql_literal(value):
    """Quote trusted metadata safely; reject escape/control characters."""
    if "\\" in value or any(ord(char) < 32 for char in value):
        raise ValueError("Unsupported character in SQL value.")
    return "'" + value.replace("'", "''") + "'"


def timestamp(value):
    """Create an explicit UTC timestamp literal for the control-table row."""
    return "TIMESTAMP " + sql_literal(utc(value).replace(tzinfo=None).isoformat(sep=" "))


def manifest_body(files):
    """Redshift Parquet manifests need exact object URLs and content lengths."""
    return json.dumps({"entries": [
        {"url": f"s3://{BUCKET}/{file.key}", "mandatory": True,
         "meta": {"content_length": file.size}}
        for file in files
    ]}).encode("utf-8")


def batch_sql(dataset, files, manifest_uri, load_id, observed_at, *, scope=PRODUCTION):
    """Render the saved transactional template with validated batch metadata."""
    if dataset not in scope.datasets or not 1 <= len(files) <= BATCH_SIZE:
        raise ValueError("Invalid dataset or batch size.")
    if len({file.key for file in files}) != len(files):
        raise ValueError("Duplicate keys in the planned batch.")

    rows = []
    for file in files:
        if not file.key.startswith(scope.datasets[dataset]):
            raise ValueError(f"Object is outside dataset prefix: {file.key}")
        rows.append("(" + ", ".join([
            sql_literal(dataset), "'incremental'", sql_literal(BUCKET),
            sql_literal(file.key), sql_literal(file.etag), str(file.size),
            timestamp(file.last_modified), timestamp(observed_at),
            sql_literal(load_id), "GETDATE()", "GETDATE()", "'transactional_copy'",
            "NULL", "NULL",
        ]) + ")")

    template = Template((SQL_DIR / "incremental_load.sql").read_text(encoding="utf-8"))
    rendered = template.substitute(
        dataset=dataset, dataset_literal=sql_literal(dataset),
        raw_schema=scope.raw_schema, registry_table=scope.registry_table,
        bucket_literal=sql_literal(BUCKET),
        file_keys=", ".join(sql_literal(file.key) for file in files),
        manifest_uri=sql_literal(manifest_uri),
        serialization_option="SERIALIZETOJSON" if dataset not in ("app_events", "driver_gps_pings") else "",
        registration_values=",\n".join(rows),
    )
    statements = sqlparse.split(rendered)
    if len(statements) != 5 or any(len(sql.encode()) > 180000 for sql in statements):
        raise ValueError("Unexpected batch statement count or statement size.")
    return statements


def apply_batch(s3, client, dataset, files, *, scope=PRODUCTION):
    """Check object identities again; write manifest; commit COPY + registry."""
    # Objects must remain immutable during COPY. This check detects changes
    # between listing and submission but cannot pin an S3 version in COPY.
    for file in files:
        metadata = s3.head_object(
            Bucket=BUCKET, Key=file.key, ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT
        )
        if s3_file(file.key, metadata, head=True) != file:
            raise RuntimeError(f"Object changed since planning: {file.key}")

    load_id = str(uuid4())
    key = f"{scope.manifest_prefix}{dataset}/{load_id}.json"
    uri = f"s3://{BUCKET}/{key}"
    statements = batch_sql(dataset, files, uri, load_id, datetime.now(timezone.utc), scope=scope)
    # The unique, retained manifest provides a reproducible audit of the batch.
    s3.put_object(
        Bucket=BUCKET, Key=key, Body=manifest_body(files),
        ContentType="application/json", IfNoneMatch="*",
        ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT,
    )
    print(f"Manifest: {uri}", flush=True)
    statement_id = run_sql.submit(client, statements)
    print(f"Batch statement ID: {statement_id}", flush=True)
    # If the wait times out, stop and inspect this ID before retrying.
    run_sql.wait_for_statement(client, statement_id, TIMEOUT)
    print(f"Committed: {dataset}, {len(files)} file(s), load_id={load_id}")


def run_dataset(s3, client, dataset, registry, apply, *, scope=PRODUCTION):
    """Display the loading plan and apply it only when explicitly requested."""
    new, skipped, missing, changed = plan_files(
        list_files(s3, scope.datasets[dataset]), registry[dataset]
    )
    print(f"{dataset:20} existing={skipped:4} new={len(new):4} "
          f"missing={len(missing):4} changed={len(changed):4}")
    for key in missing:
        print(f"  MISSING: {key}")
    for key in changed:
        print(f"  CHANGED: {key}")
    if missing or changed:
        raise RuntimeError(f"{dataset}: previously loaded objects changed or disappeared. Review before loading.")

    for file in new[:20]:
        print(f"  NEW: {file.key}")
    if len(new) > 20:
        print(f"  ... {len(new) - 20} more files")
    if apply:
        # Use bounded transactional batches. A later failure does not undo
        # earlier committed batches; reruns re-read the registry.
        for start in range(0, len(new), BATCH_SIZE):
            apply_batch(s3, client, dataset, new[start:start + BATCH_SIZE], scope=scope)
        if not new:
            print(f"{dataset}: no new files; no manifest or COPY submitted.")
    return skipped, len(new)


def main(argv=None):
    """Run a read-only plan by default, or apply to one named dataset."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=["all", *DATASETS], default="all")
    parser.add_argument("--apply", action="store_true", help="Load new files for one dataset")
    args = parser.parse_args(argv)
    if args.apply and args.dataset == "all":
        parser.error("--apply requires one named dataset; plan all datasets first.")

    try:
        session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
        if session.client("sts").get_caller_identity()["Account"] != run_sql.EXPECTED_ACCOUNT:
            raise RuntimeError("AWS profile is not the expected target account.")
        s3 = session.client("s3")
        client = session.client("redshift-data")
        registry = read_registry(client)
        datasets = list(DATASETS) if args.dataset == "all" else [args.dataset]
        mode = "APPLY" if args.apply else "PLAN ONLY (read-only)"
        print(f"Warehouse incremental loading — {mode}")
        skipped = new = 0
        for dataset in datasets:
            count_skipped, count_new = run_dataset(s3, client, dataset, registry, args.apply)
            skipped += count_skipped
            new += count_new
        print(f"SUMMARY: skipped={skipped} new={new}" +
              (f" committed={new}" if args.apply else " loaded=0"))
        return 0
    except KeyboardInterrupt:
        print("Interrupted. An already submitted batch might still be running; check its ID.", file=sys.stderr)
        return 130
    except (OSError, ValueError, RuntimeError, BotoCoreError, ClientError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
