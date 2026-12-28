import boto3
import io
import pyarrow.parquet as pq

# Configure our target AWS account and region.
session = boto3.Session(
    profile_name="cdebite-target",
    region_name="eu-north-1"
)

s3 = session.client("s3")

# Define the dataset location in our data lake.
bucket = "cdebite-data-lake-000000000000-eu-north-1"

prefix = "raw/supabase/cde_capstone_project/couriers/"

# Discover the Parquet files using pagination.
paginator = s3.get_paginator("list_objects_v2")

for page in paginator.paginate(Bucket=bucket, Prefix=prefix):

    for obj in page.get("Contents", []):

        key = obj["Key"]

        # Ignore objects that are not Parquet files.
        if not key.endswith(".parquet"):
            continue

        # Download the file into memory without modifying S3.
        response = s3.get_object(Bucket=bucket, Key=key)

        with response["Body"] as body:
            data = body.read()

        # Inspect the Parquet structure and metadata.
        parquet_file = pq.ParquetFile(io.BytesIO(data))

        print(f"\nFile: {key}")
        print(f"Records: {parquet_file.metadata.num_rows}")

        print("\nPARQUET SCHEMA")
        print(parquet_file.schema)

        print("\nARROW SCHEMA")
        print(parquet_file.schema_arrow)