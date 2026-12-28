-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for payments.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
CREATE TABLE raw_data.payments (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    amount                     DOUBLE PRECISION,
    currency                   VARCHAR(65535),
    order_id                   VARCHAR(65535),
    created_at                 TIMESTAMP,
    payment_id                 VARCHAR(65535),
    updated_at                 TIMESTAMP,
    attempt_number             BIGINT,
    payment_method             VARCHAR(65535),
    payment_status             VARCHAR(65535),
    provider_txn_ref           VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.payments
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/supabase/cde_capstone_project/payments/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
