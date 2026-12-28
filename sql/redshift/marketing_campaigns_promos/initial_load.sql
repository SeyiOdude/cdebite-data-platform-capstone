-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for marketing_campaigns_promos.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
-- Sheet business values stay as strings; parse dates and amounts in dbt.
CREATE TABLE raw_data.marketing_campaigns_promos (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    end_date                   VARCHAR(65535),
    promo_code                 VARCHAR(65535),
    start_date                 VARCHAR(65535),
    target_city                VARCHAR(65535),
    campaign_name              VARCHAR(65535),
    discount_type              VARCHAR(65535),
    discount_value             VARCHAR(65535),
    campaign_promo_id          VARCHAR(65535),
    min_order_subtotal         VARCHAR(65535)
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.marketing_campaigns_promos
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/google_sheets/marketing_campaigns_promos/Sheet1/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
