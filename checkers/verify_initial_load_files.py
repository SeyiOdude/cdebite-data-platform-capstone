"""Compare the original Redshift COPY history with current S3 metadata.

Read-only: lists S3 objects, does not download or modify them, and does not
connect to Redshift. Run from the project root:

    uv run python checkers/verify_initial_load_files.py \
        ~/cdebite_initial_load_history.txt \
        --output ~/cdebite_verified_file_inventory.json
"""

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError


# Use the existing target account and expected initial-load record counts.
PROFILE = "cdebite-target"
REGION = "eu-north-1"
ACCOUNT = "000000000000"
BUCKET = "cdebite-data-lake-000000000000-eu-north-1"
BUCKET_URI = f"s3://{BUCKET}/"
BASELINE = {  # Dataset: (Parquet files, physical records)
    "couriers": (1, 150), "order_items": (3, 38756),
    "orders": (1, 15500), "payments": (3, 17329),
    "restaurants": (3, 241), "users": (3, 2002),
    "courier_shifts_incentives": (1, 3472), "marketing_campaigns_promos": (1, 5),
    "restaurant_commission_contracts": (1, 240), "support_refunds_disputes": (1, 662),
    "app_events": (31, 77490), "driver_gps_pings": (31, 80073),
}
SNAPSHOTS = {
    "couriers", "courier_shifts_incentives", "marketing_campaigns_promos",
    "restaurant_commission_contracts", "support_refunds_disputes",
}


def read_result(text, header):
    """Read one tab-separated result block from our existing SQL runner."""
    for block in text.split("\n\n"):
        lines = block.splitlines()
        for index, line in enumerate(lines):
            if line.startswith(header):
                return list(csv.DictReader(lines[index:], delimiter="\t"))
    raise ValueError(f"Missing result: {header}")


def to_utc(value):
    """Redshift system timestamps use UTC; attach it to naive timestamps."""
    value = datetime.fromisoformat(value)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def read_history(path):
    """Validate the report's COPY counts and file paths before contacting S3."""
    text = path.read_text(encoding="utf-8")
    if "SQL execution completed successfully." not in text:
        raise ValueError("The original SQL report did not finish successfully.")

    copies = read_result(text, "table_name\tquery_id\ttransaction_id\tcopy_status\tsource_file_count")
    files = read_result(text, "table_name\tquery_id\ttransaction_id\tcopy_status\tfile_name")
    copies_by_name = {row["table_name"]: row for row in copies}
    if len(copies) != 12 or set(copies_by_name) != set(BASELINE):
        raise ValueError("Expected exactly one COPY operation for each of the 12 tables.")
    expected_files = sum(count for count, _ in BASELINE.values())
    if len(files) != expected_files or len({row["file_name"] for row in files}) != expected_files:
        raise ValueError(f"Expected exactly {expected_files} distinct historical file paths.")

    for dataset, (file_count, row_count) in BASELINE.items():
        copy = copies_by_name[dataset]
        rows = [file for file in files if file["table_name"] == dataset]
        prefix = copy["data_source"]
        if dataset in ("app_events", "driver_gps_pings"):
            expected_prefix = f"raw/telemetry/{dataset}/"
        elif dataset in SNAPSHOTS and dataset != "couriers":
            expected_prefix = f"raw/google_sheets/{dataset}/Sheet1/"
        else:
            expected_prefix = f"raw/supabase/cde_capstone_project/{dataset}/"
        if (
            prefix != BUCKET_URI + expected_prefix
            or copy["copy_status"] != "completed" or int(copy["error_count"]) != 0
            or int(copy["loaded_rows"]) != row_count
            or int(copy["source_file_count"]) != file_count
            or int(copy["file_count_scanned"]) != file_count
            or len(rows) != file_count
            or any(
                file["query_id"] != copy["query_id"]
                or file["transaction_id"] != copy["transaction_id"]
                or file["copy_status"] != "completed"
                or not file["file_name"].startswith(prefix)
                or not file["file_name"].endswith(".parquet")
                for file in rows
            )
        ):
            raise ValueError(f"Unexpected initial-load history for {dataset}.")
    return copies_by_name, files


def list_objects(s3, prefix):
    """List all current Parquet keys and metadata, handling S3 pagination."""
    paginator = s3.get_paginator("list_objects_v2")
    return {
        obj["Key"]: obj
        for page in paginator.paginate(
            Bucket=BUCKET, Prefix=prefix, ExpectedBucketOwner=ACCOUNT
        )
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    }


def object_metadata(obj):
    """Capture identity metadata without reading the object's contents."""
    if obj is None:
        return {}
    return {
        "observed_etag": obj.get("ETag", "").strip('"'),
        "observed_last_modified": obj["LastModified"].astimezone(timezone.utc).isoformat(),
        "observed_size_bytes": obj["Size"],
    }


def compare_file(obj, historical_etag, copy_started):
    """Classify evidence conservatively; never assume unknown old ETags."""
    if obj is None:
        return "MISSING"
    meta = object_metadata(obj)
    if not meta["observed_etag"] or obj["Size"] <= 0:
        return "INCOMPLETE_METADATA"
    # S3 timestamps may have second-level precision. Require the object
    # to predate COPY; a same-second or later write needs investigation.
    if obj["LastModified"].replace(microsecond=0) >= copy_started.replace(microsecond=0):
        return "MODIFIED_AT_OR_AFTER_COPY"
    if historical_etag and historical_etag != meta["observed_etag"]:
        return "ETAG_MISMATCH"
    return "METADATA_CONSISTENT"


def inspect_inventory(s3, copies, files):
    """Identify baseline files and report additional, unregistered objects."""
    result = {
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "bucket": BUCKET, "summary": [], "baseline_files": [], "additional_files": [],
        "note": "Metadata consistency is not a historical checksum match when the original ETag is absent.",
    }
    for dataset, (file_count, row_count) in BASELINE.items():
        copy = copies[dataset]
        started = to_utc(copy["start_time"])
        current = list_objects(s3, copy["data_source"].removeprefix(BUCKET_URI))
        baseline = [file for file in files if file["table_name"] == dataset]
        known = set()
        matched = 0

        for file in baseline:
            key = file["file_name"].removeprefix(BUCKET_URI)
            known.add(key)
            obj = current.get(key)
            original_etag = file["file_etag"].strip('"')
            status = compare_file(obj, original_etag, started)
            result["baseline_files"].append({
                "dataset": dataset, "key": key,
                "mode": "snapshot" if dataset in SNAPSHOTS else "incremental",
                "redshift_query_id": int(copy["query_id"]),
                "redshift_transaction_id": int(copy["transaction_id"]),
                "copy_started_at": started.isoformat(),
                "copy_completed_at": to_utc(copy["end_time"]).isoformat(),
                "historical_etag": original_etag or None,
                **object_metadata(obj), "status": status,
            })
            matched += status == "METADATA_CONSISTENT"

        # Additional paths must not be marked as already loaded.
        additional = sorted(set(current) - known)
        result["additional_files"].extend(
            {"dataset": dataset, "key": key, **object_metadata(current[key])}
            for key in additional
        )
        result["summary"].append({
            "dataset": dataset, "expected_files": file_count,
            "copy_loaded_rows": row_count, "consistent_files": matched,
            "unresolved_files": file_count - matched, "additional_files": len(additional),
        })
    return result


def load_baseline_counts(path):
    """Optional independently established counts for a new authorised generation."""
    supplied = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(supplied, dict) or set(supplied) != set(BASELINE):
        raise ValueError("Baseline count file must cover exactly the 12 expected datasets.")
    if any(not isinstance(pair, list) or len(pair) != 2 or
           any(type(n) is not int or n <= 0 for n in pair) for pair in supplied.values()):
        raise ValueError("Each dataset requires positive integer [file_count, row_count].")
    return {name: tuple(pair) for name, pair in supplied.items()}


def main():
    """Check AWS account, inspect metadata, save report and print results."""
    global BASELINE
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history_file", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline-counts", type=Path, help="Reviewed private JSON with all twelve dataset counts")
    args = parser.parse_args()
    try:
        if args.baseline_counts:
            BASELINE = load_baseline_counts(args.baseline_counts)
        copies, files = read_history(args.history_file)
        session = boto3.Session(profile_name=PROFILE, region_name=REGION)
        if session.client("sts").get_caller_identity()["Account"] != ACCOUNT:
            raise RuntimeError("Wrong AWS account for the target profile.")

        inventory = inspect_inventory(session.client("s3"), copies, files)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")

        print("CDEBITE INITIAL LOAD FILE VERIFICATION")
        print(f"{'Dataset':37} {'Expected':>8} {'Matched':>8} {'Unresolved':>10} {'Additional':>10}")
        for row in inventory["summary"]:
            print(f"{row['dataset']:37} {row['expected_files']:8} {row['consistent_files']:8} "
                  f"{row['unresolved_files']:10} {row['additional_files']:10}")
        unresolved = sum(row["unresolved_files"] for row in inventory["summary"])
        expected_files = sum(count for count, _ in BASELINE.values())
        print(f"Metadata-consistent: {expected_files - unresolved}/{expected_files}")
        print(f"Additional files: {len(inventory['additional_files'])}")
        print(f"Report saved: {args.output}")
        print(f"RESULT: {'REVIEW REQUIRED' if unresolved else 'METADATA MATCH'}")
        return 1 if unresolved else 0
    except (OSError, ValueError, KeyError, RuntimeError, BotoCoreError, ClientError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
