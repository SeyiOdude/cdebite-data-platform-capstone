"""Inspect the schema and row count of every landed CDEBite Parquet dataset.

Run from the project root:
    uv run --with boto3 --with pyarrow python checkers/inspect_all_parquet.py

The script creates redshift_schema_report.txt beside this Python file.
It reads S3 but does not modify S3 or connect to Redshift.
"""

import io
from contextlib import closing
from pathlib import Path

import boto3
import pyarrow.parquet as pq


# Use the same target account and region as our ingestion pipeline.
BUCKET = "cdebite-data-lake-000000000000-eu-north-1"
PROFILE = "cdebite-target"
REGION = "eu-north-1"
ACCOUNT = "000000000000"
MAX_FILE_SIZE = 64 * 1024 * 1024

# Each business dataset has its own S3 prefix. The expected counts are the
# previous validation snapshot, not limits or assumptions about current data.
SUPABASE = {
    "couriers": 150,
    "order_items": 38756,
    "orders": 15500,
    "payments": 17329,
    "restaurants": 241,
    "users": 2002,
}
GOOGLE_SHEETS = {
    "courier_shifts_incentives": 3472,
    "marketing_campaigns_promos": 5,
    "restaurant_commission_contracts": 240,
    "support_refunds_disputes": 662,
}
TELEMETRY = {"app_events": 77490, "driver_gps_pings": 80073}

DATASETS = [
    (name, f"raw/supabase/cde_capstone_project/{name}/", count)
    for name, count in SUPABASE.items()
] + [
    (name, f"raw/google_sheets/{name}/Sheet1/", count)
    for name, count in GOOGLE_SHEETS.items()
] + [
    (name, f"raw/telemetry/{name}/", count)
    for name, count in TELEMETRY.items()
]


def inspect_dataset(s3, name, prefix, baseline):
    """Inspect every file, grouping files with identical Arrow schemas."""
    variants = []
    total_rows = 0
    total_files = 0

    # Pagination ensures we inspect every object, even in larger datasets.
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue

            # Read one file at a time, with a memory limit suitable for the
            # small files in the current capstone. IfMatch guards against
            # changes between listing and reading the file.
            if obj["Size"] > MAX_FILE_SIZE:
                raise RuntimeError(f"File exceeds inspection limit: {key}")

            response = s3.get_object(Bucket=BUCKET, Key=key, IfMatch=obj["ETag"])
            with closing(response["Body"]) as body:
                data = body.read(MAX_FILE_SIZE + 1)
            if len(data) != obj["Size"]:
                raise RuntimeError(f"Unexpected file size: {key}")

            # Inspect the footer and schema without decoding individual rows.
            with io.BytesIO(data) as stream:
                parquet = pq.ParquetFile(stream)
                rows = parquet.metadata.num_rows
                arrow_schema = parquet.schema_arrow.remove_metadata()
                physical_schema = parquet.schema

            total_files += 1
            total_rows += rows

            # Treat both the physical Parquet schema and Arrow types as part
            # of the signature. A change in column order or type is visible.
            for variant in variants:
                if (
                    variant["arrow"].equals(arrow_schema, check_metadata=False)
                    and variant["physical"].equals(physical_schema)
                ):
                    variant["files"] += 1
                    variant["rows"] += rows
                    break
            else:
                variants.append({
                    "arrow": arrow_schema,
                    "physical": physical_schema,
                    "files": 1,
                    "rows": rows,
                    "example": key,
                })

    # The report contains schemas and metadata only, never actual row values.
    lines = [
        "=" * 75,
        f"DATASET: {name}",
        f"S3 prefix: s3://{BUCKET}/{prefix}",
        f"Files: {total_files:,}",
        f"Rows: {total_rows:,}",
        f"Previous baseline: {baseline:,}",
        f"Row difference from baseline: {total_rows - baseline:+,}",
        f"Schema variants: {len(variants)}",
    ]

    if not total_files:
        lines.append("WARNING: No Parquet files found.")
    elif len(variants) > 1:
        lines.append("WARNING: More than one schema; review before COPY.")

    for index, variant in enumerate(variants, 1):
        lines.extend([
            "",
            f"SCHEMA VARIANT {index}",
            f"Files: {variant['files']:,}; rows: {variant['rows']:,}",
            f"Example file: {variant['example']}",
            "ARROW SCHEMA (in original column order)",
            str(variant["arrow"]),
            "PHYSICAL PARQUET SCHEMA",
            str(variant["physical"]),
        ])

    print(f"{name:35} {total_files:>5,} files  {total_rows:>9,} rows  "
          f"{len(variants)} schema variant(s)", flush=True)

    # Multiple schema variants need investigation before creating a table.
    return lines, total_files, total_rows, len(variants) == 1


def main():
    """Authenticate, inspect the 12 datasets and save the schema report."""
    session = boto3.Session(profile_name=PROFILE, region_name=REGION)

    # Avoid reading from an unintended AWS account.
    if session.client("sts").get_caller_identity()["Account"] != ACCOUNT:
        raise RuntimeError("Unexpected AWS account for target profile.")

    s3 = session.client("s3")
    report = ["CDEBITE REDSHIFT PARQUET SCHEMA REPORT", ""]
    total_files = 0
    total_rows = 0
    all_consistent = True

    for name, prefix, baseline in DATASETS:
        lines, files, rows, consistent = inspect_dataset(s3, name, prefix, baseline)
        report.extend(lines)
        report.append("")
        total_files += files
        total_rows += rows
        all_consistent = all_consistent and consistent

    report.extend([
        "=" * 75,
        f"TOTAL FILES: {total_files:,}",
        f"TOTAL ROWS: {total_rows:,}",
        f"SCHEMA REVIEW: {'PASS' if all_consistent else 'REVIEW REQUIRED'}",
        "PASS means each dataset has files with one schema variant; "
        "it does not certify source completeness or Redshift compatibility.",
    ])

    # Save the report next to this script, regardless of the working directory.
    output = Path(__file__).with_name("redshift_schema_report.txt")
    output.write_text("\n".join(report) + "\n", encoding="utf-8")
    print(f"\nReport saved: {output}")
    print(f"Total: {total_files:,} files, {total_rows:,} rows")

    # A nonzero exit code signals a missing dataset or inconsistent schema.
    return 0 if all_consistent else 1


if __name__ == "__main__":
    raise SystemExit(main())
