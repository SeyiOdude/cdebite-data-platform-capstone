
##run with: uv run --no-project   --with boto3   --with pyarrow   --with 'botocore[crt]'   python validate_s3_records.py
import io
import boto3
import pyarrow.parquet as pq

from collections import defaultdict


# --------------------------------------------------
# 1. AWS CONNECTION
# --------------------------------------------------

session = boto3.Session(profile_name="cdebite-target")

s3 = session.client(
    "s3",
    region_name="eu-north-1"
)

bucket = "cdebite-data-lake-000000000000-eu-north-1"

prefix = "raw/supabase/cde_capstone_project/"


# --------------------------------------------------
# 2. PRIMARY KEY DEFINITIONS
# --------------------------------------------------

primary_keys = {
    "couriers": "courier_id",
    "order_items": "order_item_id",
    "orders": "order_id",
    "payments": "payment_id",
    "restaurants": "restaurant_id",
    "users": "user_id",
}


# --------------------------------------------------
# 3. INITIALISE TRACKING VARIABLES
# --------------------------------------------------

total_rows = 0

record_counts = defaultdict(int)

unique_keys = defaultdict(set)

null_counts = defaultdict(int)

file_counts = defaultdict(int)


# --------------------------------------------------
# 4. LIST AND PROCESS PARQUET FILES
# --------------------------------------------------

paginator = s3.get_paginator("list_objects_v2")

for page in paginator.paginate(
    Bucket=bucket,
    Prefix=prefix
):

    for obj in page.get("Contents", []):

        key = obj["Key"]

        if not key.endswith(".parquet"):
            continue

        table = key[len(prefix):].split("/")[0]

        if table not in primary_keys:
            print(f"Skipping unknown table: {table}")
            continue

        pk = primary_keys[table]

        response = s3.get_object(
            Bucket=bucket,
            Key=key
        )

        parquet = pq.ParquetFile(
            io.BytesIO(response["Body"].read())
        )

        # Retrieve record count from metadata
        rows = parquet.metadata.num_rows

        # Update counters
        total_rows += rows

        record_counts[table] += rows

        file_counts[table] += 1

        # Read primary key column
        keys = parquet.read(
            columns=[pk]
        )[pk].to_pylist()

        # Track NULL primary keys
        null_counts[table] += sum(
            value is None for value in keys
        )

        # Store non-null distinct primary keys
        unique_keys[table].update(
            value for value in keys
            if value is not None
        )

        print(f"{table:15} {rows:>10,}")


# --------------------------------------------------
# 5. GENERATE VALIDATION REPORT
# --------------------------------------------------

print("\n" + "=" * 75)

print("POSTGRESQL RAW DATA VALIDATION REPORT")

print("=" * 75)


for table, count in sorted(record_counts.items()):

    distinct = len(unique_keys[table])

    nulls = null_counts[table]

    repeated = count - distinct - nulls

    print(
        f"{table:15} "
        f"Files: {file_counts[table]:>3} | "
        f"Rows: {count:>7,} | "
        f"Distinct: {distinct:>7,} | "
        f"Repeated: {repeated:>7,} | "
        f"NULLs: {nulls:>5,}"
    )


print("-" * 75)

print(f"TOTAL RECORDS: {total_rows:,}")