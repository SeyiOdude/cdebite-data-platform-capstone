-- Keep the untransformed warehouse tables separate from dbt models.
CREATE SCHEMA IF NOT EXISTS raw_data;

-- Create the raw warehouse table for orders.
-- Column order is taken directly from the inspected Parquet schema.
-- Deliberately fail if the table exists to protect against duplicate initial loads.
-- Preserve repeated business identifiers; do not deduplicate at this layer.
-- Text widths are conservative: actual byte lengths were not profiled.
CREATE TABLE raw_data.orders (
    _airbyte_raw_id            VARCHAR(256) NOT NULL,
    _airbyte_extracted_at      TIMESTAMP NOT NULL,
    _airbyte_meta              SUPER,
    _airbyte_generation_id     BIGINT NOT NULL,
    user_id                    VARCHAR(65535),
    order_id                   VARCHAR(65535),
    placed_at                  TIMESTAMP,
    courier_id                 VARCHAR(65535),
    promo_code                 VARCHAR(65535),
    updated_at                 TIMESTAMP,
    cancelled_at               TIMESTAMP,
    delivered_at               TIMESTAMP,
    delivery_fee               DOUBLE PRECISION,
    order_status               VARCHAR(65535),
    picked_up_at               TIMESTAMP,
    preparing_at               TIMESTAMP,
    total_amount               DOUBLE PRECISION,
    restaurant_id              VARCHAR(65535),
    discount_amount            DOUBLE PRECISION,
    subtotal_amount            DOUBLE PRECISION,
    delivery_latitude          DOUBLE PRECISION,
    delivery_longitude         DOUBLE PRECISION
)
DISTSTYLE AUTO;

-- Load the physical Parquet files directly from the S3 raw landing area.
-- Use the default IAM role already attached to the Redshift namespace.
-- COPY appends rows; execute only as part of the initial-load batch.
-- SERIALIZETOJSON loads nested Airbyte metadata into SUPER.
COPY raw_data.orders
FROM 's3://cdebite-data-lake-000000000000-eu-north-1/raw/supabase/cde_capstone_project/orders/'
IAM_ROLE default
FORMAT AS PARQUET
SERIALIZETOJSON;
