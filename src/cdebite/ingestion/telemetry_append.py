"""Immutable telemetry ingest for the orchestrated append-only warehouse.

Reuses the existing configuration but deliberately never replaces landed keys.
Default plan makes only AWS metadata reads. --apply conditionally creates new
objects. If a producer changed or removed a previously landed source key, stop
for explicit correction/reconciliation rather than corrupting the raw registry.
"""
import argparse
import base64
import hashlib
from contextlib import closing

import boto3
from cdebite.ingestion import telemetry as existing

SOURCE_ACCOUNT = "000000000001"
TARGET_ACCOUNT = "000000000000"

def inventory(s3, bucket, prefix, account):
    result = {}
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix, ExpectedBucketOwner=account):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                relative = key.removeprefix(prefix)
                if not relative or relative in result:
                    raise RuntimeError("Unexpected or duplicate telemetry path.")
                result[relative] = obj
    return result

def fingerprint(obj):
    return {"source-etag": obj["ETag"].strip('"'),
            "source-last-modified": obj["LastModified"].isoformat()}

def same_object(source, target_head):
    return (source["Size"] == target_head["ContentLength"] and
            all(target_head.get("Metadata", {}).get(k) == v
                for k, v in fingerprint(source).items()))

def plan(source_s3, target_s3):
    """Check both streams in full before any copy is allowed."""
    new, skipped = [], 0
    for dataset in existing.DATASETS:
        source_prefix = f"{existing.SOURCE_ROOT}{dataset}/"
        target_prefix = f"{existing.TARGET_ROOT}{dataset}/"
        source = inventory(source_s3, existing.SOURCE_BUCKET, source_prefix, SOURCE_ACCOUNT)
        target = inventory(target_s3, existing.TARGET_BUCKET, target_prefix, TARGET_ACCOUNT)
        if not source or not target:
            raise RuntimeError(f"{dataset}: existing source and target baselines required.")
        if set(target) - set(source):
            raise RuntimeError(f"{dataset}: source is missing previously landed keys; review before ingest.")
        for relative, obj in sorted(source.items()):
            key = target_prefix + relative
            if relative in target:
                head = target_s3.head_object(Bucket=existing.TARGET_BUCKET,
                                             Key=key, ExpectedBucketOwner=TARGET_ACCOUNT)
                if (head["ETag"] != target[relative]["ETag"]
                        or head["ContentLength"] != target[relative]["Size"]
                        or head["LastModified"] != target[relative]["LastModified"]
                        or not same_object(obj, head)):
                    raise RuntimeError(f"Immutable telemetry conflict: {key}; no overwrite permitted.")
                skipped += 1
                continue
            if obj["Size"] <= 0 or obj["Size"] > existing.MAX_FILE_SIZE:
                raise RuntimeError(f"Unsupported telemetry file size: {obj['Key']}")
            new.append((obj, key))
            print(f"NEW OBJECT: {key}", flush=True)
    return new, skipped

def copy_new(source_s3, target_s3, obj, key):
    """Use a conditional GET and conditional create; do not replace keys."""
    response = source_s3.get_object(Bucket=existing.SOURCE_BUCKET, Key=obj["Key"],
                                    IfMatch=obj["ETag"], ExpectedBucketOwner=SOURCE_ACCOUNT)
    with closing(response["Body"]) as body:
        if (response["ContentLength"] != obj["Size"]
                or response["LastModified"] != obj["LastModified"]
                or response["ETag"] != obj["ETag"]):
            raise RuntimeError(f"Source changed since planning: {obj['Key']}")
        data = body.read(existing.MAX_FILE_SIZE + 1)
    if len(data) != obj["Size"]:
        raise RuntimeError(f"Source byte-count mismatch: {obj['Key']}")
    checksum = base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")
    target_s3.put_object(Bucket=existing.TARGET_BUCKET, Key=key, Body=data,
                         Metadata=fingerprint(obj), ExpectedBucketOwner=TARGET_ACCOUNT,
                         ChecksumAlgorithm="SHA256", ChecksumSHA256=checksum,
                         IfNoneMatch="*")
    print(f"TRANSFERRED: {key}", flush=True)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    source = boto3.Session(profile_name="default", region_name="eu-central-1")
    target = boto3.Session(profile_name="cdebite-target", region_name="eu-north-1")
    if source.client("sts").get_caller_identity()["Account"] != SOURCE_ACCOUNT:
        raise RuntimeError("Unexpected source account.")
    if target.client("sts").get_caller_identity()["Account"] != TARGET_ACCOUNT:
        raise RuntimeError("Unexpected target account.")
    source_s3, target_s3 = source.client("s3"), target.client("s3")
    new, skipped = plan(source_s3, target_s3)
    if args.apply:
        for obj, key in new:
            copy_new(source_s3, target_s3, obj, key)
        remaining, confirmed = plan(source_s3, target_s3)
        if remaining:
            raise RuntimeError("New source objects appeared during ingestion; review before proceeding.")
        print(f"TELEMETRY RECONCILED: transferred={len(new)} skipped={skipped} total={confirmed}")
    else:
        print(f"TELEMETRY PLAN ONLY: skipped={skipped} new={len(new)} transferred=0")

if __name__ == "__main__":
    main()
