-- Version-aware staging. Business version timestamp is distinct from ingestion time.
-- Deduplicate complete source business rows before standardizing values.
-- Conflicting payloads tied at the latest timestamp remain visible.
WITH distinct_records AS (
    SELECT DISTINCT
        city,
        latitude,
        is_active,
        longitude,
        created_at,
        updated_at,
        cuisine_type,
        restaurant_id,
        street_address,
        restaurant_name,
        avg_prep_time_mins
    FROM {{ source('supabase', 'restaurants') }}
),
normalized_versions AS (
SELECT
    NULLIF(TRIM(restaurant_id), '') AS restaurant_id,
    NULLIF(TRIM(restaurant_name), '') AS restaurant_name,
    NULLIF(TRIM(cuisine_type), '') AS cuisine_type,
    NULLIF(TRIM(city), '') AS city,
    NULLIF(TRIM(street_address), '') AS street_address,
    latitude,
    longitude,
    is_active,
    avg_prep_time_mins,
    created_at,
    updated_at
FROM distinct_records
),
ranked_versions AS (
    SELECT *, DENSE_RANK() OVER (PARTITION BY restaurant_id ORDER BY updated_at DESC NULLS LAST) AS version_rank
    FROM normalized_versions
)
SELECT
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    latitude,
    longitude,
    is_active,
    avg_prep_time_mins,
    created_at,
    updated_at
FROM ranked_versions
WHERE version_rank=1
