-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for restaurants.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
CREATE TABLE raw_data.restaurants (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    city                       VARCHAR(65535),
    latitude                   DOUBLE PRECISION,
    is_active                  BOOLEAN,
    longitude                  DOUBLE PRECISION,
    created_at                 TIMESTAMP,
    updated_at                 TIMESTAMP,
    cuisine_type               VARCHAR(65535),
    restaurant_id              VARCHAR(65535),
    street_address             VARCHAR(65535),
    restaurant_name            VARCHAR(65535),
    avg_prep_time_mins         BIGINT
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.restaurants
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/supabase/cde_capstone_project/restaurants/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
