SELECT
    NULLIF(TRIM(contract_id), '') AS contract_id,
    NULLIF(TRIM(restaurant_id), '') AS restaurant_id,
    NULLIF(TRIM(restaurant_name), '') AS restaurant_name,
    TRY_CAST(NULLIF(TRIM(effective_from), '') AS date) AS effective_from,
    TRY_CAST(NULLIF(TRIM(effective_to), '') AS date) AS effective_to,
    TRY_CAST(NULLIF(TRIM(commission_pct), '') AS decimal(18,4)) AS commission_pct,
    TRY_CAST(NULLIF(TRIM(onboarding_fee), '') AS decimal(18,4)) AS onboarding_fee
FROM {{ source('google_sheets', 'restaurant_commission_contracts') }}
