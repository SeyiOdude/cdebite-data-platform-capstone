-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for restaurant_commission_contracts.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
-- Sheet business values stay as strings; parse dates and amounts in dbt.
CREATE TABLE raw_data.restaurant_commission_contracts (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    contract_id                VARCHAR(65535),
    effective_to               VARCHAR(65535),
    restaurant_id              VARCHAR(65535),
    commission_pct             VARCHAR(65535),
    effective_from             VARCHAR(65535),
    onboarding_fee             VARCHAR(65535),
    restaurant_name            VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.restaurant_commission_contracts
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/google_sheets/restaurant_commission_contracts/Sheet1/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
