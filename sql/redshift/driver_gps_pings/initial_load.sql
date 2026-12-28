-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for driver_gps_pings.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
-- Date partitions are in S3 paths, not physical Parquet columns.
CREATE TABLE raw_data.driver_gps_pings (
    ping_id                    VARCHAR(65535),
    courier_id                 VARCHAR(65535),
    order_id                   VARCHAR(65535),
    ping_timestamp             TIMESTAMP,
    received_at                TIMESTAMP,
    latitude                   DOUBLE PRECISION,
    longitude                  DOUBLE PRECISION,
    speed_kmh                  DOUBLE PRECISION,
    heading_deg                DOUBLE PRECISION,
    accuracy_m                 DOUBLE PRECISION,
    courier_status             VARCHAR(65535),
    battery_pct                BIGINT
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
COPY raw_data.driver_gps_pings
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/telemetry/driver_gps_pings/'
IAM_ROLE default
FORMAT AS PARQUET;
