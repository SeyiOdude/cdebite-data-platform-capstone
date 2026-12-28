-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for app_events.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
-- Date partitions are in S3 paths, not physical Parquet columns.
CREATE TABLE raw_data.app_events (
    event_id                   VARCHAR(65535),
    session_id                 VARCHAR(65535),
    user_id                    VARCHAR(65535),
    order_id                   VARCHAR(65535),
    restaurant_id              VARCHAR(65535),
    event_name                 VARCHAR(65535),
    event_timestamp            TIMESTAMP,
    ingested_at                TIMESTAMP,
    promo_code                 VARCHAR(65535),
    device_platform            VARCHAR(65535),
    app_version                VARCHAR(65535),
    city                       VARCHAR(65535),
    event_properties           VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
COPY raw_data.app_events
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/telemetry/app_events/'
IAM_ROLE default
FORMAT AS PARQUET;
