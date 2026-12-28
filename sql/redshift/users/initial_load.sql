-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for users.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
CREATE TABLE raw_data.users (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    city                       VARCHAR(65535),
    email                      VARCHAR(65535),
    user_id                    VARCHAR(65535),
    full_name                  VARCHAR(65535),
    signup_at                  TIMESTAMP,
    updated_at                 TIMESTAMP,
    phone_number               VARCHAR(65535),
    account_status             VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.users
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/supabase/cde_capstone_project/users/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
