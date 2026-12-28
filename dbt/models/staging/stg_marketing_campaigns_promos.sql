SELECT
    NULLIF(TRIM(campaign_promo_id), '') AS campaign_promo_id,
    NULLIF(TRIM(campaign_name), '') AS campaign_name,
    NULLIF(TRIM(promo_code), '') AS promo_code,
    NULLIF(TRIM(target_city), '') AS target_city,
    LOWER(NULLIF(TRIM(discount_type), '')) AS discount_type,
    TRY_CAST(NULLIF(TRIM(discount_value), '') AS decimal(18,4)) AS discount_value,
    TRY_CAST(NULLIF(TRIM(min_order_subtotal), '') AS decimal(18,4)) AS min_order_subtotal,
    TRY_CAST(NULLIF(TRIM(start_date), '') AS date) AS start_date,
    TRY_CAST(NULLIF(TRIM(end_date), '') AS date) AS end_date
FROM {{ source('google_sheets', 'marketing_campaigns_promos') }}
