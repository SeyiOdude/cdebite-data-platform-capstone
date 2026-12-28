"""Generate a reviewable initial registry SQL file from verified COPY evidence.

Publication-only reproduction helper. No AWS calls, writes to Redshift or
automatic approval. Run only after confirming committed COPY and raw counts.
The input must be a fresh private report from verify_initial_load_files.py.
"""
import argparse
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL_PATH = ROOT / "sql/redshift/control/initialize_loaded_files.sql"
DATASETS = {
    **{name: ("incremental", f"raw/supabase/cde_capstone_project/{name}/")
       for name in ("orders", "order_items", "payments", "restaurants", "users")},
    "couriers": ("snapshot", "raw/supabase/cde_capstone_project/couriers/"),
    **{name: ("snapshot", f"raw/google_sheets/{name}/Sheet1/")
       for name in ("courier_shifts_incentives", "marketing_campaigns_promos",
                    "restaurant_commission_contracts", "support_refunds_disputes")},
    **{name: ("incremental", f"raw/telemetry/{name}/")
       for name in ("app_events", "driver_gps_pings")},
}


def integer(value, description):
    if type(value) is not int or value <= 0:
        raise ValueError(f"Invalid positive integer: {description}")
    return value


def timestamp(value):
    """Require an explicit timezone; write UTC timestamps to Redshift."""
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include timezone.")
    return dt.astimezone(timezone.utc)


def sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def sql_time(dt):
    return "TIMESTAMP " + sql_string(dt.replace(tzinfo=None).isoformat(sep=" "))


def build_sql(report, expected_bucket, template):
    """Validate all membership before constructing one DDL + INSERT batch."""
    if report.get("bucket") != expected_bucket or "000000000000" in expected_bucket:
        raise ValueError("Bucket mismatch or placeholder configuration.")
    if report.get("additional_files") != []:
        raise ValueError("Additional objects require review; refuse baseline seed.")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", expected_bucket):
        raise ValueError("Unexpected S3 bucket name.")
    observed_at = timestamp(report["observed_at"])
    summaries = report["summary"]
    if len(summaries) != len(DATASETS) or {s["dataset"] for s in summaries} != set(DATASETS):
        raise ValueError("Exactly twelve dataset summaries required.")
    by_dataset = {}
    for s in summaries:
        n = integer(s["expected_files"], "expected file count")
        integer(s["copy_loaded_rows"], "COPY row count")
        if s["consistent_files"] != n or s["unresolved_files"] != 0 or s["additional_files"] != 0:
            raise ValueError("All file evidence must be resolved, with no additional files.")
        by_dataset[s["dataset"]] = n

    files = report["baseline_files"]
    if not files or len(files) > 500 or len(files) != sum(by_dataset.values()):
        raise ValueError("Unexpected file count; this capstone seed supports up to 500 files.")
    counts = dict.fromkeys(DATASETS, 0)
    copy_ids = {}
    seen = set()
    rows = []
    for f in files:
        name = f["dataset"]
        if name not in DATASETS:
            raise ValueError("Unexpected dataset.")
        mode, prefix = DATASETS[name]
        key = f["key"]
        etag = f["observed_etag"]
        if (f["mode"] != mode or f["status"] != "METADATA_CONSISTENT"
                or not re.fullmatch(r"[A-Za-z0-9_./=\-]+", key)
                or not key.startswith(prefix) or not key.endswith(".parquet")
                or key in seen or len(key) > 1024
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", etag)):
            raise ValueError("Invalid, ambiguous, or duplicate object evidence.")
        historical = f.get("historical_etag")
        if historical and historical != etag:
            raise ValueError("Historical ETag mismatch.")
        seen.add(key)
        counts[name] += 1
        size = integer(f["observed_size_bytes"], "object bytes")
        query_id = integer(f["redshift_query_id"], "query ID")
        tx_id = integer(f["redshift_transaction_id"], "transaction ID")
        pair = (query_id, tx_id)
        if name in copy_ids and copy_ids[name] != pair:
            raise ValueError("Multiple COPY operations for one dataset.")
        copy_ids[name] = pair
        started = timestamp(f["copy_started_at"])
        completed = timestamp(f["copy_completed_at"])
        modified = timestamp(f["observed_last_modified"])
        if not modified.replace(microsecond=0) < started.replace(microsecond=0) <= completed <= observed_at:
            raise ValueError("Inconsistent COPY/object/observation timestamps.")
        values = [
            sql_string(name), sql_string(mode), sql_string(expected_bucket),
            sql_string(key), sql_string(etag), str(size), sql_time(modified),
            sql_time(observed_at), sql_string(f"baseline-{query_id}"),
            sql_time(completed), "GETDATE()", "'baseline_metadata'",
            str(query_id), str(tx_id),
        ]
        rows.append("    (" + ", ".join(values) + ")")
    if counts != by_dataset or len(set(copy_ids.values())) != len(DATASETS):
        raise ValueError("Dataset membership or COPY identity mismatch.")
    # The DDL template contains exactly CREATE SCHEMA and CREATE TABLE. The
    # public file intentionally omits the old private INSERT and key history.
    if "INSERT INTO" in template.upper() or "CREATE TABLE control.loaded_files" not in template:
        raise ValueError("Unexpected or already seeded DDL template.")
    return (
        "-- Generated from reviewed private COPY evidence; run once only.\n"
        + template.rstrip()
        + "\n\nINSERT INTO control.loaded_files (dataset, load_mode, s3_bucket, s3_key, "
          "etag, size_bytes, s3_last_modified, metadata_observed_at, load_id, loaded_at, "
          "registered_at, registration_method, redshift_query_id, redshift_transaction_id)\nVALUES\n"
        + ",\n".join(rows) + ";\n"
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--inventory", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--confirm-copy-committed", action="store_true",
                    help="Operator has independently confirmed COPY transactions and counts")
    args = ap.parse_args()
    if not args.confirm_copy_committed:
        ap.error("Independent review and --confirm-copy-committed are required.")
    try:
        # Read the existing loader's account-specific bucket literal, without
        # importing boto3 or contacting an AWS service.
        loader = (ROOT / "src/cdebite/warehouse/incremental.py").read_text()
        match = re.search(r'^BUCKET = "([^"]+)"$', loader, re.M)
        if not match:
            raise ValueError("Unable to establish configured bucket.")
        report = json.loads(args.inventory.read_text())
        result = build_sql(report, match[1], DDL_PATH.read_text())
        out = args.output.resolve()
        if out.is_relative_to(ROOT):
            raise ValueError("Place generated registry SQL outside the repository.")
        if out.suffix != ".sql":
            raise ValueError("Output must be a .sql file.")
        # Exclusive creation, private permissions; never overwrite old evidence.
        fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(result)
    except (OSError, KeyError, TypeError, ValueError) as exc:
        ap.exit(1, f"BLOCKED: {exc}\n")
    print("SEED SQL PREPARED: no AWS calls or warehouse writes. Inspect before apply.")


if __name__ == "__main__":
    main()
