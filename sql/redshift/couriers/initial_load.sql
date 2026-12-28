-- Keep untransformed warehouse tables separate from downstream dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Column order follows the actual Airbyte Parquet schema.
-- No IF NOT EXISTS: an accidental repeat of this initial-load batch fails
-- instead of silently appending another snapshot.
CREATE TABLE raw_data.couriers (
    _airbyte_raw_id          VARCHAR(256) NOT NULL,
    _airbyte_extracted_at    TIMESTAMP NOT NULL, -- Treat as UTC.
    _airbyte_meta            SUPER,              -- Nested Airbyte metadata.
    _airbyte_generation_id   BIGINT NOT NULL,
    city                     VARCHAR(512),
    full_name                VARCHAR(1024),
    courier_id               VARCHAR(256),
    created_at               TIMESTAMP,          -- Treat as UTC.
    phone_number             VARCHAR(128),
    vehicle_type             VARCHAR(256)
)
DISTSTYLE AUTO;

-- Load the Parquet snapshot directly from our S3 raw landing area.
-- SERIALIZETOJSON preserves the nested metadata in a SUPER column.
-- Execute as part of initial_load, not repeatedly by itself: COPY appends.
COPY raw_data.couriers
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/supabase/cde_capstone_project/couriers/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
