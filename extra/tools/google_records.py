#uv run --no-project   --with boto3   --with pyarrow   --with 'botocore[crt]'   python google_records.py
import io
import boto3
import pyarrow.parquet as pq
from collections import defaultdict

session = boto3.Session(profile_name="cdebite-target")
s3 = session.client("s3", region_name="eu-north-1")

bucket = "cdebite-data-lake-000000000000-eu-north-1"
prefix = "raw/google_sheets/"

counts = defaultdict(int)
paginator = s3.get_paginator("list_objects_v2")

for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
    for obj in page.get("Contents", []):
        key = obj["Key"]

        if not key.endswith(".parquet"):
            continue

        spreadsheet = key[len(prefix):].split("/")[0]

        response = s3.get_object(Bucket=bucket, Key=key)
        parquet = pq.ParquetFile(
            io.BytesIO(response["Body"].read())
        )

        counts[spreadsheet] += parquet.metadata.num_rows

print("GOOGLE SHEETS VALIDATION REPORT")
print("=" * 60)

for spreadsheet, rows in sorted(counts.items()):
    print(f"{spreadsheet:40} {rows:>8,}")

print("=" * 60)
print(f"TOTAL RECORDS: {sum(counts.values()):,}")