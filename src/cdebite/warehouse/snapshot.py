"""Read-only snapshot planning and explicitly approved full refreshes.

A source's successful full-refresh run must identify the complete file set.
Never infer a complete snapshot from an S3 timestamp or by loading all history.
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from string import Template
from uuid import uuid4

import boto3
import sqlparse

from cdebite.warehouse import incremental as common
from cdebite.warehouse import run_sql


# These five datasets are full snapshots, never incremental appends.
DATASETS = {
    "couriers": "raw/supabase/cde_capstone_project/couriers/",
    "courier_shifts_incentives": "raw/google_sheets/courier_shifts_incentives/Sheet1/",
    "marketing_campaigns_promos": "raw/google_sheets/marketing_campaigns_promos/Sheet1/",
    "restaurant_commission_contracts": "raw/google_sheets/restaurant_commission_contracts/Sheet1/",
    "support_refunds_disputes": "raw/google_sheets/support_refunds_disputes/Sheet1/",
}
SQL_DIR = Path("sql/redshift/snapshots")
MAX_FILES = 50


def read_registry(client):
    """Read all current snapshot memberships, using the existing registry."""
    sql = (SQL_DIR / "read_snapshot_registry.sql").read_text(encoding="utf-8")
    statement_id = client.execute_statement(
        WorkgroupName=run_sql.WORKGROUP, Database=run_sql.DATABASE, Sql=sql,
        Parameters=[{"name": "bucket", "value": common.BUCKET}],
    )["Id"]
    print(f"Snapshot registry query ID: {statement_id}", flush=True)
    run_sql.wait_for_statement(client, statement_id, common.TIMEOUT)
    result = {dataset: {} for dataset in DATASETS}
    for page in client.get_paginator("get_statement_result").paginate(Id=statement_id):
        for row in page.get("Records", []):
            dataset, key, etag, size, modified = map(run_sql.decode_field, row)
            if dataset not in DATASETS or not key.startswith(DATASETS[dataset]):
                raise ValueError(f"Unexpected snapshot registration: {dataset}/{key}")
            if key in result[dataset]:
                raise ValueError(f"Duplicate snapshot registration: {key}")
            result[dataset][key] = common.File(key, etag, int(size), common.utc(modified))
    return result


def validate_inventory(document, dataset, current):
    """Require a nonempty, explicitly identified snapshot and exact S3 metadata."""
    if (document["dataset"] != dataset or not isinstance(document["source_run_id"], str)
            or not document["source_run_id"].strip()):
        raise ValueError("Inventory must name the dataset and completed source run.")
    rows = document["expected_rows"]
    if type(rows) is not int or rows <= 0:
        raise ValueError("Expected rows must be a positive integer; empty snapshots are not supported.")
    entries = document["files"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_FILES:
        raise ValueError(f"Expected between 1 and {MAX_FILES} approved snapshot files.")
    approved = {}
    for entry in entries:
        key = entry["key"]
        if not key.startswith(DATASETS[dataset]) or not key.endswith(".parquet"):
            raise ValueError(f"File outside dataset prefix: {key}")
        file = common.s3_file(key, {
            "ETag": entry["etag"], "Size": entry["size_bytes"],
            "LastModified": entry["last_modified"],
        })
        if key in approved:
            raise ValueError(f"Repeated approved file key: {key}")
        if current.get(key) != file:
            raise ValueError(f"Approved file missing or changed in S3: {key}")
        approved[key] = file
    return approved, rows


def plan_status(current, registered, approved=None):
    """Without an approved inventory, never guess which files form a snapshot."""
    if not registered:
        raise RuntimeError("Snapshot baseline registry is empty. Refusing refresh.")
    if approved is not None:
        return "UNCHANGED" if approved == registered else "REFRESH_READY"
    return "UNCHANGED" if current == registered else "REVIEW_REQUIRED"


def refresh_sql(dataset, old, new, rows, uri, load_id, observed_at):
    """Render the transactional refresh with guarded current snapshot identity."""
    if dataset not in DATASETS or not 1 <= len(old) <= MAX_FILES or not 1 <= len(new) <= MAX_FILES:
        raise ValueError("Invalid snapshot scope or file count.")
    if type(rows) is not int or rows <= 0:
        raise ValueError("Expected row count must be positive.")
    literal, stamp = common.sql_literal, common.timestamp
    for membership in (old, new):
        for key, file in membership.items():
            if key != file.key or not key.startswith(DATASETS[dataset]):
                raise ValueError(f"Invalid snapshot file: {key}")

    # Match every previous key, ETag, size and UTC timestamp after the lock.
    old_matches = " OR ".join(
        f"(s3_key = {literal(f.key)} AND etag = {literal(f.etag)} "
        f"AND size_bytes = {f.size} AND s3_last_modified = {stamp(f.last_modified)})"
        for f in old.values()
    )
    values = []
    for f in new.values():
        values.append("(" + ", ".join([
            literal(dataset), "'snapshot'", literal(common.BUCKET),
            literal(f.key), literal(f.etag), str(f.size),
            stamp(f.last_modified), stamp(observed_at), literal(load_id),
            "GETDATE()", "GETDATE()", "'transactional_copy'", "NULL", "NULL",
        ]) + ")")

    sql = Template((SQL_DIR / "refresh_snapshot.sql").read_text(encoding="utf-8")).substitute(
        dataset=dataset, dataset_literal=literal(dataset), bucket_literal=literal(common.BUCKET),
        old_count=len(old), old_identity_matches=old_matches,
        expected_rows=rows, manifest_uri=literal(uri), registration_values=",\n".join(values),
    )
    statements = sqlparse.split(sql)
    if len(statements) != 10 or any(len(s.encode()) > 180000 for s in statements):
        raise ValueError("Unexpected refresh statement count or size.")
    return statements


def apply_refresh(s3, client, dataset, registered, approved, rows, document):
    """Recheck the reviewed files and perform one atomic warehouse refresh."""
    # Recheck each exact file before submitting COPY. Producers must keep its
    # bytes immutable during COPY; a HEAD check cannot pin a Redshift S3 version.
    for f in approved.values():
        metadata = s3.head_object(Bucket=common.BUCKET, Key=f.key,
                                  ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT)
        if common.s3_file(f.key, metadata, head=True) != f:
            raise RuntimeError(f"Snapshot object changed since approval: {f.key}")

    load_id = str(uuid4())
    base = f"manifests/redshift/snapshots/{dataset}/{load_id}"
    manifest_key = base + ".json"
    uri = f"s3://{common.BUCKET}/{manifest_key}"
    statements = refresh_sql(dataset, registered, approved, rows, uri, load_id,
                             datetime.now(timezone.utc))
    # Keep both the exact COPY manifest and the operator-reviewed inventory.
    for key, body in ((manifest_key, common.manifest_body(approved.values())),
                      (base + ".inventory.json", json.dumps(document).encode("utf-8"))):
        s3.put_object(Bucket=common.BUCKET, Key=key, Body=body,
                      ContentType="application/json", IfNoneMatch="*",
                      ExpectedBucketOwner=run_sql.EXPECTED_ACCOUNT)

    print(f"Manifest: {uri}", flush=True)
    statement_id = run_sql.submit(client, statements)
    print(f"Refresh statement ID: {statement_id}", flush=True)
    run_sql.wait_for_statement(client, statement_id, common.TIMEOUT)
    print(f"SNAPSHOT REFRESH: COMMITTED — {dataset}, {rows} rows, {len(approved)} files")


def main(argv=None):
    """Preview all five snapshots, or apply one explicitly approved inventory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=["all", *DATASETS], default="all")
    parser.add_argument("--inventory", type=Path, help="Complete verified snapshot JSON")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if (args.apply or args.inventory) and args.dataset == "all":
        parser.error("Choose one named dataset when using an inventory or --apply.")
    if args.apply and not args.inventory:
        parser.error("--apply requires a complete verified --inventory.")

    try:
        document = json.loads(args.inventory.read_text(encoding="utf-8")) if args.inventory else None
        session = boto3.Session(profile_name=run_sql.AWS_PROFILE, region_name=run_sql.AWS_REGION)
        if session.client("sts").get_caller_identity()["Account"] != run_sql.EXPECTED_ACCOUNT:
            raise RuntimeError("Unexpected AWS account.")
        s3, client = session.client("s3"), session.client("redshift-data")
        registry = read_registry(client)
        selected = list(DATASETS) if args.dataset == "all" else [args.dataset]
        counts = {"UNCHANGED": 0, "REVIEW_REQUIRED": 0, "REFRESH_READY": 0, "REFRESHED": 0}
        print("SNAPSHOT APPLY" if args.apply else "SNAPSHOT PLAN ONLY (read-only)")

        for dataset in selected:
            registered = registry[dataset]
            current = common.list_files(s3, DATASETS[dataset])
            approved, rows = validate_inventory(document, dataset, current) if document is not None else (None, None)
            status = plan_status(current, registered, approved)
            print(f"{dataset:34} registered={len(registered)} s3_files={len(current)} status={status}")
            if status == "REVIEW_REQUIRED":
                print("  Complete verified snapshot inventory required before any refresh.")
            if status == "REFRESH_READY" and args.apply:
                apply_refresh(s3, client, dataset, registered, approved, rows, document)
                status = "REFRESHED"
            counts[status] += 1

        print("SUMMARY: " + " ".join(f"{k.lower()}={v}" for k, v in counts.items()))
        return 1 if counts["REVIEW_REQUIRED"] else 0
    except KeyboardInterrupt:
        print("Interrupted. Inspect the printed statement ID before retrying.", file=sys.stderr)
        return 130
    except Exception as error:
        print(f"SNAPSHOT ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
