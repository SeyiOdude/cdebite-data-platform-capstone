"""Ingest CDEBite telemetry from the source S3 account into the data lake.

The pipeline preserves the original Parquet files and date partitions. It
uses object metadata to identify files that are new or have changed.

Usage (from the project root):
    uv run python -m cdebite.ingestion.telemetry          # Dry run
    uv run python -m cdebite.ingestion.telemetry --apply  # Transfer files
"""

import argparse  # Reads command-line options, such as --apply.
import base64  # Converts the binary SHA-256 digest to S3's required format.
import hashlib  # Calculates the checksum used to check upload integrity.
import logging  # Reports actions, errors and the final execution summary.
from contextlib import closing  # Ensures the S3 response stream is closed.

import boto3  # AWS SDK for Python.
from botocore.exceptions import ClientError  # Errors returned by AWS APIs.


# ---------------------------------------------------------------------------
# Pipeline configuration
# ---------------------------------------------------------------------------

# Source and target buckets belong to different AWS accounts and regions.
SOURCE_BUCKET = "replace-with-authorised-telemetry-bucket"
TARGET_BUCKET = "cdebite-data-lake-000000000000-eu-north-1"

# Only these two telemetry datasets are in scope for this pipeline.
DATASETS = ("app_events", "driver_gps_pings")

# The source root is replaced with the target root when generating object keys.
# The remaining dataset name, year, month, day and filename are preserved.
SOURCE_ROOT = "cdebite/"
TARGET_ROOT = "raw/telemetry/"

# Files are read into memory one at a time. Limit each file to 64 MiB to
# avoid unexpectedly large allocations on our local WSL development machine.
MAX_FILE_SIZE = 64 * 1024 * 1024


# ---------------------------------------------------------------------------
# Idempotency check
# ---------------------------------------------------------------------------


def object_exists_unchanged(s3, key, metadata, size):
    """Return True when the destination already contains the expected object.

    The file size, source ETag and source modification timestamp act as an
    object fingerprint. This lets us skip files already ingested, instead of
    downloading and uploading them on every pipeline execution.

    An ETag is used here as a change indicator, not as a universal checksum
    of file contents. An independent SHA-256 checksum is used for uploads.
    """

    try:
        # HEAD retrieves information about an object without downloading it.
        response = s3.head_object(
            Bucket=TARGET_BUCKET,
            Key=key,
        )
    except ClientError as exc:
        # A missing object is normal during the initial ingestion.
        # In that case, return False so the pipeline knows it must copy it.
        if exc.response["Error"]["Code"] in (
            "404", "NoSuchKey", "NotFound"
        ):
            return False

        # Do not treat access denied or other AWS errors as missing objects.
        # Propagate unexpected errors so the job fails visibly and can be fixed.
        raise

    # An object is considered unchanged only when its size AND all source
    # fingerprint metadata fields match the values listed in the source bucket.
    return (
        response["ContentLength"] == size
        and all(
            response["Metadata"].get(k) == v
            for k, v in metadata.items()
        )
    )


# ---------------------------------------------------------------------------
# Cross-account ingestion
# ---------------------------------------------------------------------------


def ingest_telemetry(apply=False):
    """Discover telemetry objects and optionally transfer new/changed files.

    apply=False is the safe default: list and inspect objects, but do not
    write to S3. apply=True enables actual transfers. Unexpected errors are
    allowed to propagate, so an incomplete run cannot silently report success.
    """

    # STEP 1: Establish two independent AWS sessions.
    # The source profile provides read access to the original dataset.
    # The target profile provides write access to our CDEBite data lake.
    # Credentials are resolved from the local AWS profiles, not hard-coded.
    source_session = boto3.Session(
        profile_name="default",
        region_name="eu-central-1",
    )

    target_session = boto3.Session(
        profile_name="cdebite-target",
        region_name="eu-north-1",
    )

    # STEP 2: Verify the AWS account identities using STS before accessing data.
    # This guard prevents an incorrectly configured profile from accidentally
    # reading from or writing to a different AWS account.
    source_account = source_session.client(
        "sts"
    ).get_caller_identity()["Account"]

    target_account = target_session.client(
        "sts"
    ).get_caller_identity()["Account"]

    if source_account != "000000000001":
        raise RuntimeError("Unexpected source AWS account")

    if target_account != "000000000000":
        raise RuntimeError("Unexpected target AWS account")

    # Create an S3 client from each session so reads and writes use their own
    # account-specific credentials and regional endpoint.
    source_s3 = source_session.client("s3")
    target_s3 = target_session.client("s3")

    # Counters describe what happened during this execution, not the lifetime
    # number of objects in S3.
    transferred = 0
    skipped = 0
    planned = 0

    # STEP 3: Discover source files using a paginator.
    # A single ListObjectsV2 response can return only a limited number of keys;
    # pagination lets us process every page, including future partitions.
    paginator = source_s3.get_paginator("list_objects_v2")

    for dataset in DATASETS:
        # Example: cdebite/app_events/.
        prefix = f"{SOURCE_ROOT}{dataset}/"

        for page in paginator.paginate(
            Bucket=SOURCE_BUCKET,
            Prefix=prefix,
        ):
            # Contents may be absent if the prefix contains no objects.
            for obj in page.get("Contents", []):
                source_key = obj["Key"]

                # Ignore folder markers and any non-Parquet files.
                if not source_key.endswith(".parquet"):
                    continue

                # STEP 4: Map each source object to a deterministic target key.
                # Example:
                # cdebite/app_events/year=2026/month=10/day=01/part.parquet
                # becomes:
                # raw/telemetry/app_events/year=2026/month=10/day=01/part.parquet
                # Re-running the pipeline uses that same destination key.
                target_key = (
                    TARGET_ROOT
                    + source_key.removeprefix(SOURCE_ROOT)
                )

                # Store the source object fingerprint as S3 user metadata.
                # A future run can compare these values without downloading
                # the destination file or keeping a separate local state file.
                metadata = {
                    "source-etag": obj["ETag"].strip('"'),
                    "source-last-modified": (
                        obj["LastModified"].isoformat()
                    ),
                }

                # STEP 5: Skip unchanged files (idempotency).
                if object_exists_unchanged(
                    target_s3,
                    target_key,
                    metadata,
                    obj["Size"],
                ):
                    logging.info("SKIPPED: %s", target_key)
                    skipped += 1
                    continue

                # The dry run stops here for new or changed files. It reports
                # the proposed write but does not download or upload the data.
                if not apply:
                    logging.info("WOULD COPY: %s", target_key)
                    planned += 1
                    continue

                # STEP 6: Read the source object, subject to our memory guard.
                if obj["Size"] > MAX_FILE_SIZE:
                    raise RuntimeError(
                        f"File exceeds memory limit: {source_key}"
                    )

                # IfMatch prevents copying an unexpected object version if its
                # ETag has changed between discovery and retrieval.
                response = source_s3.get_object(
                    Bucket=SOURCE_BUCKET,
                    Key=source_key,
                    IfMatch=obj["ETag"],
                )

                # Read the original binary Parquet file without parsing or
                # transforming its rows. closing() releases the response even
                # if the read raises an exception.
                with closing(response["Body"]) as body:
                    data = body.read()

                # A file with an unexpected byte count must not be uploaded.
                if len(data) != obj["Size"]:
                    raise RuntimeError(
                        f"File size mismatch: {source_key}"
                    )

                # STEP 7: Calculate the SHA-256 digest of the downloaded bytes.
                # S3 expects the digest encoded in Base64, rather than the
                # hexadecimal string typically produced by hexdigest().
                checksum = base64.b64encode(
                    hashlib.sha256(data).digest()
                ).decode("ascii")

                # STEP 8: Upload the original bytes and the source fingerprint.
                # The checksum enables S3 to validate the uploaded data.
                # A changed source object replaces the active object at this
                # destination key; S3 versioning can retain previous versions.
                target_s3.put_object(
                    Bucket=TARGET_BUCKET,
                    Key=target_key,
                    Body=data,
                    Metadata=metadata,
                    ChecksumAlgorithm="SHA256",
                    ChecksumSHA256=checksum,
                )

                # Increment the transfer counter only after the upload returns
                # successfully. If a later file fails, an unchanged file can
                # be skipped during the next execution.
                transferred += 1
                logging.info("TRANSFERRED: %s", target_key)

    # STEP 9: Report the outcome of this run for manual validation today and
    # operational monitoring when this module is integrated with Airflow.
    logging.info(
        "SUMMARY: transferred=%s skipped=%s planned=%s",
        transferred,
        skipped,
        planned,
    )


# ---------------------------------------------------------------------------
# Command-line entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    # Configure consistent, timestamped logs for pipeline troubleshooting.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    # --apply is an opt-in flag. Without it, args.apply is False and the
    # pipeline performs a dry run. No write occurs until explicitly requested.
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    # Keeping this call behind the __main__ guard means another module can
    # later import ingest_telemetry without launching the ingestion immediately.
    ingest_telemetry(apply=args.apply)
