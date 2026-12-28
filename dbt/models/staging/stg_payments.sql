-- Version-aware staging. Business version timestamp is distinct from ingestion time.
-- Deduplicate complete source business rows before standardizing values.
-- Conflicting payloads tied at the latest timestamp remain visible.
WITH distinct_records AS (
    SELECT DISTINCT
        amount,
        currency,
        order_id,
        created_at,
        payment_id,
        updated_at,
        attempt_number,
        payment_method,
        payment_status,
        provider_txn_ref
    FROM {{ source('supabase', 'payments') }}
),
normalized_versions AS (
SELECT
    NULLIF(TRIM(payment_id), '') AS payment_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    attempt_number,
    LOWER(NULLIF(TRIM(payment_method), '')) AS payment_method,
    LOWER(NULLIF(TRIM(payment_status), '')) AS payment_status,
    UPPER(NULLIF(TRIM(currency), '')) AS currency,
    CAST(amount AS DECIMAL(18,4)) AS amount,
    NULLIF(TRIM(provider_txn_ref), '') AS provider_txn_ref,
    created_at,
    updated_at
FROM distinct_records
),
ranked_versions AS (
    SELECT *, DENSE_RANK() OVER (PARTITION BY payment_id ORDER BY updated_at DESC NULLS LAST) AS version_rank
    FROM normalized_versions
)
SELECT
    payment_id,
    order_id,
    attempt_number,
    payment_method,
    payment_status,
    currency,
    amount,
    provider_txn_ref,
    created_at,
    updated_at
FROM ranked_versions
WHERE version_rank=1
