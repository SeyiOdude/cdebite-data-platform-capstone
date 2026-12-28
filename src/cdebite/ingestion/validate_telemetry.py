"""Reconcile the original telemetry Parquet files with the CDEBite data lake.

Run after ingestion and while no other job is changing these files:
    uv run python -m cdebite.ingestion.validate_telemetry

This is a read-only check. Exit code 0 means reconciliation passed;
exit code 1 means it failed. AWS or Parquet errors also stop the program.

The checks cover both October 2026 datasets and any additional partitions
present in the source or target. Row counts come from Parquet metadata.
"""

import calendar
import hashlib
import io
import re
from contextlib import closing
from datetime import date

import boto3
import pyarrow.parquet as pq


# ---------------------------------------------------------------------------
# Configuration: use the same settings as the telemetry ingestion pipeline.
# ---------------------------------------------------------------------------

SOURCE_BUCKET = "replace-with-authorised-telemetry-bucket"
TARGET_BUCKET = "cdebite-data-lake-000000000000-eu-north-1"
SOURCE_ROOT = "cdebite/"
TARGET_ROOT = "raw/telemetry/"
DATASETS = ("app_events", "driver_gps_pings")

# October 2026 is the original delivery. All 31 days should be represented
# in each dataset. Extra months are compared too, but not required to be full.
EXPECTED_YEAR = 2026
EXPECTED_MONTH = 10
MAX_FILE_SIZE = 64 * 1024 * 1024

# Match Hive-style date partitions and accept multiple files per day.
PARTITION_PATTERN = re.compile(
    r"year=(\d{4})/month=(\d{2})/day=(\d{2})/[^/]+\.parquet"
)


def list_parquet_files(s3, bucket, prefix):
    """Return a mapping of relative file paths to S3 object metadata."""
    files = {}
    paginator = s3.get_paginator("list_objects_v2")

    # A paginator ensures the comparison includes all files, not just
    # the first page returned by the S3 API.
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                # Remove the source/target prefix so identical relative paths
                # can be compared across the two buckets.
                relative_key = obj["Key"].removeprefix(prefix)
                files[relative_key] = obj

    return files


def get_partitions(files):
    """Extract calendar dates and identify invalid partition paths."""
    partitions = set()
    invalid_keys = []

    for key in files:
        match = PARTITION_PATTERN.fullmatch(key)

        if match is None:
            invalid_keys.append(key)
            continue

        # Validate real dates: for example, October 32 must not be accepted.
        try:
            year, month, day = map(int, match.groups())
            partitions.add(date(year, month, day))
        except ValueError:
            invalid_keys.append(key)

    return partitions, invalid_keys


def inspect_parquet(s3, bucket, obj):
    """Download one file and return its row count and SHA-256 fingerprint."""
    # This matches the ingestion pipeline's in-memory file size limit.
    # Large files should use a streaming or range-read implementation.
    if obj["Size"] > MAX_FILE_SIZE:
        raise RuntimeError(f"File exceeds validation limit: {obj['Key']}")

    # IfMatch stops the read if the object has changed since it was listed.
    response = s3.get_object(
        Bucket=bucket,
        Key=obj["Key"],
        IfMatch=obj["ETag"],
    )

    # Close the response stream even if reading raises an exception.
    with closing(response["Body"]) as body:
        data = body.read(MAX_FILE_SIZE + 1)

    if len(data) != obj["Size"]:
        raise ValueError(f"Unexpected file size: {obj['Key']}")

    # Read the row count from the Parquet footer instead of loading the
    # complete dataset into a pandas DataFrame.
    with io.BytesIO(data) as buffer:
        rows = pq.read_metadata(buffer).num_rows

    # Compare the actual file bytes. S3 ETags are not reliable universal
    # content checksums, especially for multipart uploads.
    checksum = hashlib.sha256(data).hexdigest()
    return rows, checksum


def print_details(label, values):
    """Print problematic keys or dates without hiding individual differences."""
    for value in sorted(values):
        print(f"  {label}: {value}")


def validate_dataset(source_s3, target_s3, dataset):
    """Compare one dataset and return True only if every check passes."""
    source_files = list_parquet_files(
        source_s3, SOURCE_BUCKET, f"{SOURCE_ROOT}{dataset}/"
    )
    target_files = list_parquet_files(
        target_s3, TARGET_BUCKET, f"{TARGET_ROOT}{dataset}/"
    )

    # Dictionary keys are relative paths, including partition and filename.
    source_keys = set(source_files)
    target_keys = set(target_files)
    missing_files = source_keys - target_keys
    unexpected_files = target_keys - source_keys

    source_dates, invalid_source = get_partitions(source_files)
    target_dates, invalid_target = get_partitions(target_files)

    # Generate every expected day of the initial October delivery.
    days_in_month = calendar.monthrange(EXPECTED_YEAR, EXPECTED_MONTH)[1]
    expected_dates = {
        date(EXPECTED_YEAR, EXPECTED_MONTH, day)
        for day in range(1, days_in_month + 1)
    }

    missing_source_dates = expected_dates - source_dates
    missing_target_dates = expected_dates - target_dates

    # Compare partitions with the source as well as the expected calendar.
    different_partitions = source_dates != target_dates

    source_rows = 0
    target_rows = 0
    size_mismatches = []
    row_mismatches = []
    checksum_mismatches = []

    print(f"\nValidating {dataset} ...", flush=True)

    # The union includes missing or unexpected files in the reported totals.
    # Each file is downloaded once, then released before the next iteration.
    for key in sorted(source_keys | target_keys):
        source_info = source_files.get(key)
        target_info = target_files.get(key)

        if source_info is not None:
            left_rows, left_hash = inspect_parquet(
                source_s3, SOURCE_BUCKET, source_info
            )
            source_rows += left_rows

        if target_info is not None:
            right_rows, right_hash = inspect_parquet(
                target_s3, TARGET_BUCKET, target_info
            )
            target_rows += right_rows

        # Files present on only one side are already recorded as differences.
        # Compare per-file integrity only when both copies exist.
        if source_info is not None and target_info is not None:
            if source_info["Size"] != target_info["Size"]:
                size_mismatches.append(key)
            if left_rows != right_rows:
                row_mismatches.append(key)
            if left_hash != right_hash:
                checksum_mismatches.append(key)

    print(f"{'Metric':<24} {'Source':>12} {'Target':>12}")
    print("-" * 50)
    print(f"{'Parquet files':<24} {len(source_keys):>12,} {len(target_keys):>12,}")
    print(f"{'Date partitions':<24} {len(source_dates):>12,} {len(target_dates):>12,}")
    print(f"{'Records':<24} {source_rows:>12,} {target_rows:>12,}")
    print(
        f"{'Bytes':<24} "
        f"{sum(obj['Size'] for obj in source_files.values()):>12,} "
        f"{sum(obj['Size'] for obj in target_files.values()):>12,}"
    )

    # Display details of anything that prevents a clean reconciliation.
    print_details("Missing target file", missing_files)
    print_details("Unexpected target file", unexpected_files)
    print_details("Missing expected source date", missing_source_dates)
    print_details("Missing expected target date", missing_target_dates)
    print_details("Source-only partition", source_dates - target_dates)
    print_details("Target-only partition", target_dates - source_dates)
    print_details("Invalid source partition path", invalid_source)
    print_details("Invalid target partition path", invalid_target)
    print_details("File size mismatch", size_mismatches)
    print_details("File row count mismatch", row_mismatches)
    print_details("SHA-256 mismatch", checksum_mismatches)

    passed = not any((
        not source_keys,
        not target_keys,
        missing_files,
        unexpected_files,
        missing_source_dates,
        missing_target_dates,
        different_partitions,
        invalid_source,
        invalid_target,
        size_mismatches,
        row_mismatches,
        checksum_mismatches,
        source_rows != target_rows,
    ))

    print(f"RESULT: {'PASS' if passed else 'FAIL'}")
    return passed


def main():
    """Verify AWS identities, reconcile both datasets and return an exit code."""
    # Separate sessions allow access to buckets in different AWS accounts.
    source_session = boto3.Session(
        profile_name="default", region_name="eu-central-1"
    )
    target_session = boto3.Session(
        profile_name="cdebite-target", region_name="eu-north-1"
    )

    # Fail early if the AWS profiles resolve to unexpected accounts.
    if source_session.client("sts").get_caller_identity()["Account"] != "000000000001":
        raise RuntimeError("Unexpected source AWS account")
    if target_session.client("sts").get_caller_identity()["Account"] != "000000000000":
        raise RuntimeError("Unexpected target AWS account")

    source_s3 = source_session.client("s3")
    target_s3 = target_session.client("s3")

    print("CDEBITE TELEMETRY RECONCILIATION REPORT")
    print("=" * 50)

    # Evaluate both datasets even if the first one fails validation.
    results = [
        validate_dataset(source_s3, target_s3, dataset)
        for dataset in DATASETS
    ]

    passed = all(results)
    print("\n" + "=" * 50)
    print(f"OVERALL VALIDATION: {'PASS' if passed else 'FAIL'}")

    # Nonzero exit codes let shell scripts, CI/CD and Airflow detect failures.
    return 0 if passed else 1


if __name__ == "__main__":
    # SystemExit transfers the result to the operating system.
    raise SystemExit(main())
