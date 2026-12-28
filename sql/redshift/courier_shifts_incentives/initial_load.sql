-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for courier_shifts_incentives.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
-- Sheet business values stay as strings; parse dates and amounts in dbt.
CREATE TABLE raw_data.courier_shifts_incentives (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    city                       VARCHAR(65535),
    shift_id                   VARCHAR(65535),
    courier_id                 VARCHAR(65535),
    shift_end_ts               VARCHAR(65535),
    vehicle_type               VARCHAR(65535),
    shift_start_ts             VARCHAR(65535),
    base_hourly_rate           VARCHAR(65535),
    peak_bonus_per_order       VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.courier_shifts_incentives
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/google_sheets/courier_shifts_incentives/Sheet1/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
