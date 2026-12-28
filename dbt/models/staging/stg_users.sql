-- Version-aware staging. Business version timestamp is distinct from ingestion time.
-- Deduplicate complete source business rows before standardizing values.
-- Conflicting payloads tied at the latest timestamp remain visible.
WITH distinct_records AS (
    SELECT DISTINCT
        city,
        email,
        user_id,
        full_name,
        signup_at,
        updated_at,
        phone_number,
        account_status
    FROM {{ source('supabase', 'users') }}
),
normalized_versions AS (
SELECT
    NULLIF(TRIM(user_id), '') AS user_id,
    NULLIF(TRIM(city), '') AS city,
    LOWER(NULLIF(TRIM(account_status), '')) AS account_status,
    signup_at,
    updated_at
FROM distinct_records
),
ranked_versions AS (
    SELECT *, DENSE_RANK() OVER (PARTITION BY user_id ORDER BY updated_at DESC NULLS LAST) AS version_rank
    FROM normalized_versions
)
SELECT
    user_id,
    city,
    account_status,
    signup_at,
    updated_at
FROM ranked_versions
WHERE version_rank=1
